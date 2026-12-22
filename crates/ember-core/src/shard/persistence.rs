//! Shard snapshot writing, serialization, and startup recovery.

use std::collections::VecDeque;
use std::future::Future;
use std::path::Path;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use compact_str::CompactString;
use ember_persistence::aof::{AofRecord, StagedAof};
use ember_persistence::format::FormatError;
use ember_persistence::recovery::{self, RecoveryError, RecoveryResult};
use ember_persistence::snapshot::{self, SnapEntry, SnapValue, SnapshotWriter};
use indexmap::IndexSet;
use tokio::sync::{mpsc, oneshot};
use tracing::{error, info, warn};

use crate::keyspace::{Entry, EntryMap, EvictionPolicy, Keyspace};
use crate::types::Value;

use super::{aof, dispatch, ShardPersistenceConfig, ShardResponse};

/// Number of unemitted keys scanned per cooperative chunk during a background snapshot.
const BG_SAVE_CHUNK_SIZE: usize = 256;

/// Target batch byte size above which a CoW batch is flushed to the writer
/// channel early instead of waiting for [`BG_SAVE_CHUNK_SIZE`] entries.
const BG_SAVE_BATCH_TARGET_BYTES: usize = 256 * 1024;

/// Bounded number of entry batches in flight between the shard task and the
/// background `spawn_blocking` snapshot writer.
const BG_SAVE_CHANNEL_CAPACITY: usize = 32;

/// Bounded number of entry batches in flight between a shard task and a
/// replica full-sync stream sender.
const REPL_SYNC_CHANNEL_CAPACITY: usize = 8;

/// Default memory cap for post-T0 AOF records buffered during a background
/// snapshot before skipping AOF compaction (safe because the live AOF is
/// already anchored at `Checkpoint(S_new)`).
const DEFAULT_MAX_POST_AOF_BYTES: usize = 64 * 1024 * 1024;

/// Default memory cap for queued CoW overflow batches when the disk writer
/// cannot keep up with incoming mutations.
const DEFAULT_MAX_READY_BATCH_BYTES: usize = 64 * 1024 * 1024;

/// Default memory cap for T1->T2 tail AOF records buffered while `.aof.tmp`
/// is staged off-thread in `spawn_blocking`.
const DEFAULT_MAX_TAIL_AOF_BYTES: usize = 8 * 1024 * 1024;

/// Minimum buffer cap applied when `max_memory` is configured to a small value.
const MIN_BG_SAVE_BUFFER_BYTES: usize = 1024 * 1024;

/// Minimum tail AOF cap applied when `max_memory` is configured to a small value.
const MIN_TAIL_AOF_BYTES: usize = 512 * 1024;

/// Memory bounds for an in-flight forkless background snapshot.
#[derive(Debug, Clone, Copy)]
pub(super) struct BgSaveLimits {
    /// Maximum bytes buffered in `post_snapshot_aof` during snapshotting.
    pub(super) max_post_aof_bytes: usize,
    /// Maximum bytes buffered in `batch` + `ready_batches` during snapshotting.
    pub(super) max_ready_batch_bytes: usize,
    /// Maximum bytes buffered in `tail_aof` while `.aof.tmp` stages off-thread.
    pub(super) max_tail_aof_bytes: usize,
}

impl BgSaveLimits {
    /// Derives sensible memory caps from `keyspace`'s `max_memory` setting.
    pub(super) fn for_keyspace(keyspace: &Keyspace) -> Self {
        match keyspace.memory_config().0 {
            Some(max_memory) => {
                let quarter =
                    (max_memory / 4).clamp(MIN_BG_SAVE_BUFFER_BYTES, DEFAULT_MAX_POST_AOF_BYTES);
                Self {
                    max_post_aof_bytes: quarter,
                    max_ready_batch_bytes: quarter,
                    max_tail_aof_bytes: (quarter / 8)
                        .clamp(MIN_TAIL_AOF_BYTES, DEFAULT_MAX_TAIL_AOF_BYTES),
                }
            }
            None => Self {
                max_post_aof_bytes: DEFAULT_MAX_POST_AOF_BYTES,
                max_ready_batch_bytes: DEFAULT_MAX_READY_BATCH_BYTES,
                max_tail_aof_bytes: DEFAULT_MAX_TAIL_AOF_BYTES,
            },
        }
    }
}

/// Estimates the in-memory footprint of a single queued [`SnapEntry`].
#[inline]
fn snap_entry_bytes(entry: &SnapEntry) -> usize {
    entry
        .estimated_size()
        .saturating_add(std::mem::size_of::<SnapEntry>())
}

/// Loads the shard's snapshot and replays its AOF into `keyspace`, returning
/// the recovery summary or the first fatal format/I/O error encountered.
pub(super) fn recover(
    keyspace: &mut Keyspace,
    pcfg: &ShardPersistenceConfig,
    shard_id: u16,
    #[cfg(feature = "protobuf")] schema_registry: Option<&crate::schema::SharedSchemaRegistry>,
) -> Result<RecoveryResult, RecoveryError> {
    // Everything recovered was stored once already, so it must neither be
    // refused for memory nor evict other recovered keys.
    let (max_memory, eviction_policy) = keyspace.memory_config();
    keyspace.update_memory_config(None, EvictionPolicy::NoEviction);

    let hold = crate::time::hold_expiry();
    let mut target = KeyspaceRecovery {
        keyspace: &mut *keyspace,
        #[cfg(feature = "protobuf")]
        schema_registry,
        restore_error: None,
    };
    #[cfg(feature = "encryption")]
    let result = match pcfg.encryption_key {
        Some(ref key) => {
            recovery::recover_shard_encrypted(&pcfg.data_dir, shard_id, key, &mut target)
        }
        None => recovery::recover_shard(&pcfg.data_dir, shard_id, &mut target),
    };
    #[cfg(not(feature = "encryption"))]
    let result = recovery::recover_shard(&pcfg.data_dir, shard_id, &mut target);

    let restore_error = target.restore_error;
    keyspace.update_memory_config(max_memory, eviction_policy);
    drop(hold);
    keyspace.remove_expired();

    if let Some(source) = restore_error {
        return Err(RecoveryError::Snapshot {
            path: snapshot::snapshot_path(&pcfg.data_dir, shard_id),
            source,
        });
    }

    let result = result?;
    if result.loaded_snapshot || result.replayed_aof {
        info!(
            shard_id,
            recovered_keys = keyspace.len(),
            snapshot = result.loaded_snapshot,
            aof = result.replayed_aof,
            "recovered shard state"
        );
    }
    Ok(result)
}

/// Recovery target that feeds snapshot entries and AOF records into a
/// [`Keyspace`]. AOF records are converted into [`ShardRequest`](super::ShardRequest)
/// and run through [`dispatch`] so replay matches live command semantics.
struct KeyspaceRecovery<'a> {
    keyspace: &'a mut Keyspace,
    #[cfg(feature = "protobuf")]
    schema_registry: Option<&'a crate::schema::SharedSchemaRegistry>,
    restore_error: Option<FormatError>,
}

impl recovery::Recover for KeyspaceRecovery<'_> {
    fn restore(&mut self, key: String, value: SnapValue, ttl: Option<Duration>) {
        if self.restore_error.is_some() {
            return;
        }
        match snap_to_value(value) {
            Ok(val) => self.keyspace.restore(key, val, ttl),
            Err(e) => self.restore_error = Some(e),
        }
    }

    fn apply(&mut self, record: AofRecord) {
        if self.restore_error.is_some() {
            return;
        }
        let Some(request) = aof::from_aof_record(record) else {
            return;
        };
        let response = dispatch(
            self.keyspace,
            request,
            None,
            #[cfg(feature = "protobuf")]
            self.schema_registry,
        );
        match response {
            ShardResponse::Err(e) => warn!("aof replay: record failed to apply: {e}"),
            ShardResponse::WrongType => warn!("aof replay: record failed with WRONGTYPE"),
            ShardResponse::OutOfMemory => warn!("aof replay: record failed with OOM"),
            _ => {}
        }
    }
}

/// Serializes the current shard state to bytes in memory for replication.
pub(super) fn handle_serialize_snapshot(
    keyspace: &Keyspace,
    shard_id: u16,
    offset: u64,
) -> ShardResponse {
    let entries: Vec<SnapEntry> = keyspace
        .iter_live_entries()
        .map(|(key, value, expires_at_ms)| to_snap_entry(key, value, expires_at_ms))
        .collect();

    match snapshot::write_snapshot_bytes(shard_id, &entries) {
        Ok(data) => ShardResponse::SnapshotData {
            shard_id,
            offset,
            data,
        },
        Err(e) => {
            warn!(shard_id, "snapshot serialization failed: {e}");
            ShardResponse::Err(format!("ERR snapshot failed: {e}"))
        }
    }
}

/// Collects protobuf schema registration records when both protobuf and AOF are
/// active so a fresh post-snapshot AOF preserves every registered schema.
fn collect_schema_records(
    has_aof: bool,
    shard_id: u16,
    #[cfg(feature = "protobuf")] schema_registry: Option<&crate::schema::SharedSchemaRegistry>,
) -> Result<Vec<AofRecord>, String> {
    #[cfg(feature = "protobuf")]
    {
        if !has_aof {
            return Ok(Vec::new());
        }
        let Some(registry) = schema_registry else {
            return Ok(Vec::new());
        };
        match registry.read() {
            Ok(reg) => Ok(reg
                .iter_schemas()
                .map(|(name, descriptor)| AofRecord::ProtoRegister {
                    name: name.to_owned(),
                    descriptor: descriptor.clone(),
                })
                .collect()),
            Err(_) => {
                warn!(shard_id, "schema registry lock poisoned during snapshot");
                Err("ERR schema registry lock poisoned".into())
            }
        }
    }
    #[cfg(not(feature = "protobuf"))]
    {
        let _ = (has_aof, shard_id);
        Ok(Vec::new())
    }
}

/// Writes a snapshot to disk synchronously, then truncates and re-anchors the
/// AOF when AOF persistence is active.
///
/// When protobuf is enabled and an AOF is active, registered schemas are
/// re-persisted into the fresh AOF before syncing so they survive restarts.
pub(super) fn handle_snapshot(
    keyspace: &Keyspace,
    persistence: Option<&ShardPersistenceConfig>,
    aof: Option<&mut aof::AofLog>,
    shard_id: u16,
    #[cfg(feature = "protobuf")] schema_registry: Option<&crate::schema::SharedSchemaRegistry>,
) -> ShardResponse {
    let Some(pcfg) = persistence else {
        return ShardResponse::Err("ERR persistence not configured".into());
    };

    // Collect schemas before writing/truncating so a poisoned registry lock
    // fails cleanly instead of leaving an AOF without its schema records.
    let schema_records = match collect_schema_records(
        aof.is_some(),
        shard_id,
        #[cfg(feature = "protobuf")]
        schema_registry,
    ) {
        Ok(records) => records,
        Err(msg) => return ShardResponse::Err(msg),
    };

    let path = snapshot::snapshot_path(&pcfg.data_dir, shard_id);
    let result = write_snapshot(
        keyspace,
        &path,
        shard_id,
        #[cfg(feature = "encryption")]
        pcfg.encryption_key.as_ref(),
    );

    match result {
        Ok((count, snapshot_id)) => {
            if let Some(aof) = aof {
                if let Err(e) = aof.reset_after_snapshot(snapshot_id, &schema_records) {
                    warn!(shard_id, "aof truncate failed: {e}");
                    return ShardResponse::Err(format!("ERR aof truncate failed: {e}"));
                }
            }
            info!(shard_id, entries = count, "snapshot written");
            ShardResponse::Ok
        }
        Err(e) => {
            warn!(shard_id, "snapshot failed: {e}");
            ShardResponse::Err(format!("ERR snapshot failed: {e}"))
        }
    }
}

/// Messages sent from a shard task to its `spawn_blocking` snapshot writer.
///
/// An explicit [`Finish`](Self::Finish) sentinel ensures that an aborted or
/// panicked shard dropping `writer_tx` mid-save never causes the writer to
/// rename a truncated `.snap.tmp` over the live snapshot file.
enum SnapshotMsg {
    Batch(Vec<SnapEntry>),
    Finish,
}

/// Whether an active background snapshot was requested by a client command
/// (`BGSAVE` / `BGREWRITEAOF` / periodic save) or triggered internally by
/// encrypted-AOF auto-rekeying.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum BgSaveOrigin {
    Client,
    AutoRekey,
}

/// Completion summary produced when a background snapshot (and its optional
/// off-thread AOF compaction phase) finishes completely.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct BgSaveFinished {
    pub(super) origin: BgSaveOrigin,
    pub(super) succeeded: bool,
}

/// Result of Phase 1 (`Snapshotting`) completion.
pub(super) enum SnapshotPhaseOutcome {
    /// Snapshot succeeded and transitioned into Phase 2 off-thread AOF compaction.
    Compacting(BgSaveState),
    /// The background save finished completely (succeeded, skipped compaction, or failed).
    Finished(BgSaveFinished),
}

#[cfg(test)]
impl SnapshotPhaseOutcome {
    fn into_compacting(self) -> Option<BgSaveState> {
        match self {
            Self::Compacting(bg) => Some(bg),
            Self::Finished(_) => None,
        }
    }
}

/// Per-shard state for an in-flight forkless point-in-time background snapshot
/// and its off-thread AOF compaction phase.
///
/// # Crash-safety protocol
/// 1. At T0 (on a clean burst boundary), a non-zero `snapshot_id` is generated
///    upfront. When AOF is enabled and healthy, `[Checkpoint(snapshot_id),
///    ...schema_records]` is appended and `sync_all()`'d into the live AOF
///    BEFORE any post-T0 writes occur and BEFORE `.snap.tmp` is created.
///    - If the snapshot later aborts before `.snap` rename, recovery treats the
///      unmatched `Checkpoint(snapshot_id)` in the live AOF as a no-op.
///    - If a crash or ENOSPC occurs after `.snap.tmp -> .snap(snapshot_id)`
///      rename and before AOF compaction finishes, recovery finds
///      `Checkpoint(snapshot_id)` in the live AOF and replays every post-T0
///      write and schema with zero data loss.
/// 2. While in [`BgSavePhase::Snapshotting`]:
///    - Any mutating command targeting a key in `unemitted` CoW-captures its
///      pre-mutation entry before mutating the keyspace.
///    - `FLUSHDB` / `FLUSHDB ASYNC` moves the owned `EntryMap` out of
///      `Keyspace` in O(1) without cloning, and cooperative draining emits
///      remaining unemitted entries by value (zero 2x RAM spike).
///    - `batch + ready_batches` is bounded by `max_ready_batch_bytes`; exceeding
///      the cap cleanly aborts the snapshot without touching live `.snap`/`.aof`.
///    - `post_snapshot_aof` is bounded by `max_post_aof_bytes`; exceeding the
///      cap drops the delta buffer and skips AOF compaction (safe because the
///      live AOF is already anchored at `snapshot_id`).
/// 3. Once the snapshot writer finishes (`T1`), if AOF compaction is needed,
///    the state transitions to [`BgSavePhase::CompactingAof`]: `.aof.tmp`
///    streaming encoding and `sync_all()` run in `spawn_blocking` while
///    concurrent T1->T2 mutations buffer into a bounded `tail_aof`. At `T2`,
///    only the small tail (if any) + atomic rename execute on the shard thread.
pub(super) struct BgSaveState {
    phase: BgSavePhase,
    /// Pre-assigned non-zero snapshot ID written into both the live AOF
    /// checkpoint at T0 and the snapshot trailer.
    snapshot_id: u64,
    /// True if `Checkpoint(snapshot_id)` + `schema_records` were durably synced
    /// into the live AOF at T0.
    aof_pre_anchored: bool,
    /// True if post-snapshot or tail AOF buffering exceeded its memory cap so
    /// AOF compaction is skipped (safe whenever `aof_pre_anchored` is true).
    compaction_skipped: bool,
    /// True for `BGREWRITEAOF`: skipping AOF compaction due to delta buffer
    /// caps must report an error instead of falsely reporting `ok`.
    require_aof_compaction: bool,
    /// Memory caps governing CoW and AOF delta buffers.
    limits: BgSaveLimits,
    /// Shard ID for diagnostic logging.
    shard_id: u16,
    /// Whether this background save was client-initiated or an internal auto-rekey.
    origin: BgSaveOrigin,
    /// Optional completion notifier supplied by `StartBackgroundSnapshot`.
    done: Option<oneshot::Sender<Result<(), String>>>,
}

/// Detached keyspace entries captured on `FLUSHDB` / `FLUSHDB ASYNC`.
///
/// Uses [`Owned`](Self::Owned) when a single snapshot consumer needs the
/// flushed map (zero-clone draining by value), and [`Shared`](Self::Shared)
/// when multiple concurrent CoW consumers (e.g. `BGSAVE` + replica full sync)
/// share the same flushed T0 map in O(1).
pub(super) enum FlushedEntries {
    Owned(EntryMap),
    Shared(Arc<EntryMap>),
}

impl From<EntryMap> for FlushedEntries {
    fn from(entries: EntryMap) -> Self {
        Self::Owned(entries)
    }
}

impl FlushedEntries {
    fn take_snap_entry(&mut self, key: CompactString, keyspace: &Keyspace) -> Option<SnapEntry> {
        match self {
            Self::Owned(flushed) => {
                let entry = flushed.swap_remove(key.as_str())?;
                if !crate::time::is_expired(entry.expires_at_ms) {
                    Some(into_snap_entry(key.into(), entry, keyspace))
                } else {
                    keyspace.defer_drop_value(entry.value);
                    None
                }
            }
            Self::Shared(flushed) => {
                let entry = flushed.get(key.as_str())?;
                if !crate::time::is_expired(entry.expires_at_ms) {
                    Some(to_snap_entry(
                        key.as_str(),
                        &entry.value,
                        entry.expires_at_ms,
                    ))
                } else {
                    None
                }
            }
        }
    }

    fn release(self, keyspace: &Keyspace) {
        match self {
            Self::Owned(entries) => keyspace.defer_drop_entries(entries),
            Self::Shared(shared) => {
                if let Ok(entries) = Arc::try_unwrap(shared) {
                    keyspace.defer_drop_entries(entries);
                }
            }
        }
    }
}

enum BgSavePhase {
    Snapshotting(Box<SnapshottingState>),
    CompactingAof(CompactingAofState),
}

struct SnapshottingState {
    /// Keys that existed at T0 and have not yet been captured.
    /// `IndexSet` gives O(1) `swap_remove` on CoW writes and O(1) `pop` during
    /// cooperative chunked draining with no duplicate key storage.
    unemitted: IndexSet<CompactString, ahash::RandomState>,
    /// Detached `EntryMap` moved out of `Keyspace` on `FLUSHDB` / `FLUSHDB ASYNC`
    /// so remaining unemitted entries drain incrementally without cloning the
    /// entire keyspace.
    flushed_entries: Option<FlushedEntries>,
    /// Current batch being accumulated before queuing for the writer.
    batch: Vec<SnapEntry>,
    /// Estimated in-memory bytes of entries currently in `batch`.
    batch_bytes: usize,
    /// Overflow batches captured synchronously when the bounded channel was
    /// temporarily full, paired with each batch's estimated byte footprint.
    ready_batches: VecDeque<(Vec<SnapEntry>, usize)>,
    /// Total estimated in-memory bytes across `ready_batches`.
    ready_batch_bytes: usize,
    /// Bounded channel to the `spawn_blocking` writer task. Dropped (`None`)
    /// only after [`SnapshotMsg::Finish`] has been enqueued (or on abort/error).
    writer_tx: Option<mpsc::Sender<SnapshotMsg>>,
    /// True once all entries have been sent but [`SnapshotMsg::Finish`] hit a
    /// full channel and must be sent on the next `ReadyToFeed`.
    finish_pending: bool,
    /// Receives the final `(entry_count, snapshot_id)` or I/O error from the
    /// `spawn_blocking` writer task.
    writer_done: oneshot::Receiver<Result<(u32, u64), FormatError>>,
    /// Protobuf schema registration records captured at T0 (empty when no AOF).
    schema_records: Vec<AofRecord>,
    /// All AOF mutation records applied between T0 and T1.
    post_snapshot_aof: Vec<AofRecord>,
    /// Estimated in-memory bytes across `post_snapshot_aof`.
    post_snapshot_aof_bytes: usize,
    /// Set once the writer channel closes early or this snapshot is aborted.
    writer_failed: bool,
    /// Explicit error message when the shard aborts the snapshot (e.g. CoW cap).
    aborted_reason: Option<String>,
}

struct CompactingAofState {
    /// Number of entries written to the completed snapshot (for logging).
    entry_count: u32,
    /// Receives the staged `.aof.tmp` handle or I/O error from `spawn_blocking`.
    compactor_done: oneshot::Receiver<Result<StagedAof, FormatError>>,
    /// AOF records applied between T1 (compaction start) and T2 (atomic swap).
    tail_aof: Vec<AofRecord>,
    /// Estimated in-memory bytes across `tail_aof`.
    tail_aof_bytes: usize,
}

/// Async event driven by the shard's `select!` loop while a background snapshot
/// or its AOF compaction is in progress.
pub(super) enum BgSaveEvent {
    /// The bounded writer channel has capacity for the next chunk of entries.
    ReadyToFeed,
    /// The bounded writer channel closed early because the writer task exited.
    WriterChannelClosed,
    /// The background snapshot writer task finished.
    SnapshotCompleted(Result<Result<(u32, u64), FormatError>, oneshot::error::RecvError>),
    /// The background `.aof.tmp` staging task finished.
    AofCompactionCompleted(Result<Result<StagedAof, FormatError>, oneshot::error::RecvError>),
}

/// Starts a forkless point-in-time background snapshot on this shard.
///
/// Generates `S_new` upfront, durably writes and fsyncs
/// `[Checkpoint(S_new), ...schema_records]` into the live AOF when active and
/// healthy, captures the live key set, and spawns the `spawn_blocking` writer
/// task.
pub(super) fn start_bg_save(
    keyspace: &Keyspace,
    persistence: Option<&ShardPersistenceConfig>,
    aof: Option<&mut aof::AofLog>,
    shard_id: u16,
    done: Option<oneshot::Sender<Result<(), String>>>,
    #[cfg(feature = "protobuf")] schema_registry: Option<&crate::schema::SharedSchemaRegistry>,
) -> Result<BgSaveState, String> {
    start_bg_save_with_limits(
        keyspace,
        persistence,
        aof,
        shard_id,
        done,
        BgSaveLimits::for_keyspace(keyspace),
        #[cfg(feature = "protobuf")]
        schema_registry,
    )
}

pub(super) fn start_bg_save_with_limits(
    keyspace: &Keyspace,
    persistence: Option<&ShardPersistenceConfig>,
    aof: Option<&mut aof::AofLog>,
    shard_id: u16,
    done: Option<oneshot::Sender<Result<(), String>>>,
    limits: BgSaveLimits,
    #[cfg(feature = "protobuf")] schema_registry: Option<&crate::schema::SharedSchemaRegistry>,
) -> Result<BgSaveState, String> {
    let Some(pcfg) = persistence else {
        return Err("ERR persistence not configured".into());
    };

    let has_aof = aof.is_some();
    let schema_records = collect_schema_records(
        has_aof,
        shard_id,
        #[cfg(feature = "protobuf")]
        schema_registry,
    )?;

    let snapshot_id = snapshot::generate_snapshot_id();

    // Anchor the live AOF at T0 BEFORE any post-T0 mutation and BEFORE spawning
    // the snapshot writer so `.snap` can never become `snapshot_id` ahead of
    // `Checkpoint(snapshot_id)` in the live AOF.
    //
    // When `cannot_append()` is already set (`sync_failed_latched` from Linux
    // fsyncgate, or an encrypted AOF that reached `MAX_ENCRYPTED_FRAMES`),
    // writes are rejected for the entire BGSAVE, so zero post-T0 writes can
    // occur and we allow BGSAVE to proceed so compaction can install a fresh AOF.
    let aof_pre_anchored = if let Some(aof) = aof {
        if aof.cannot_append() {
            false
        } else {
            aof.anchor_bg_save(snapshot_id, &schema_records)
                .map_err(|e| format!("ERR aof checkpoint failed: {e}"))?;
            true
        }
    } else {
        false
    };

    let mut unemitted =
        IndexSet::with_capacity_and_hasher(keyspace.len(), ahash::RandomState::default());
    for key in keyspace.iter_live_keys() {
        unemitted.insert(key.clone());
    }

    let path = snapshot::snapshot_path(&pcfg.data_dir, shard_id);
    #[cfg(feature = "encryption")]
    let encryption_key = pcfg.encryption_key.clone();

    let (writer_tx, mut writer_rx) = mpsc::channel::<SnapshotMsg>(BG_SAVE_CHANNEL_CAPACITY);
    let (done_tx, done_rx) = oneshot::channel();

    tokio::task::spawn_blocking(move || {
        let result = run_snapshot_writer(
            &path,
            shard_id,
            snapshot_id,
            #[cfg(feature = "encryption")]
            encryption_key.as_ref(),
            &mut writer_rx,
        );
        let _ = done_tx.send(result);
    });

    let mut snap = SnapshottingState {
        unemitted,
        flushed_entries: None,
        batch: Vec::new(),
        batch_bytes: 0,
        ready_batches: VecDeque::new(),
        ready_batch_bytes: 0,
        writer_tx: Some(writer_tx),
        finish_pending: false,
        writer_done: done_rx,
        schema_records,
        post_snapshot_aof: Vec::new(),
        post_snapshot_aof_bytes: 0,
        writer_failed: false,
        aborted_reason: None,
    };
    // Empty keyspace: enqueue Finish immediately so the writer finalizes.
    snap.finish_feeding_if_done();

    Ok(BgSaveState {
        phase: BgSavePhase::Snapshotting(Box::new(snap)),
        snapshot_id,
        aof_pre_anchored,
        compaction_skipped: false,
        require_aof_compaction: false,
        limits,
        shard_id,
        origin: BgSaveOrigin::Client,
        done,
    })
}

/// Creates an encrypted or plaintext [`SnapshotWriter`] using a pre-assigned
/// non-zero `snapshot_id`.
fn create_snapshot_writer_with_id(
    path: &Path,
    shard_id: u16,
    snapshot_id: u64,
    #[cfg(feature = "encryption")] encryption_key: Option<
        &ember_persistence::encryption::EncryptionKey,
    >,
) -> Result<SnapshotWriter, FormatError> {
    #[cfg(feature = "encryption")]
    if let Some(key) = encryption_key {
        return SnapshotWriter::create_encrypted_with_id(path, shard_id, key, snapshot_id);
    }
    SnapshotWriter::create_with_id(path, shard_id, snapshot_id)
}

/// Runs on Tokio's blocking thread pool: receives entry batches over `rx`,
/// encodes/encrypts them into a temp snapshot file tagged with `snapshot_id`,
/// and only fsyncs and atomically renames into `path` after receiving
/// [`SnapshotMsg::Finish`].
fn run_snapshot_writer(
    path: &Path,
    shard_id: u16,
    snapshot_id: u64,
    #[cfg(feature = "encryption")] encryption_key: Option<
        &ember_persistence::encryption::EncryptionKey,
    >,
    rx: &mut mpsc::Receiver<SnapshotMsg>,
) -> Result<(u32, u64), FormatError> {
    let mut writer = create_snapshot_writer_with_id(
        path,
        shard_id,
        snapshot_id,
        #[cfg(feature = "encryption")]
        encryption_key,
    )?;

    let mut count = 0u32;
    let mut finished = false;
    while let Some(msg) = rx.blocking_recv() {
        match msg {
            SnapshotMsg::Batch(batch) => {
                for entry in &batch {
                    writer.write_entry(entry)?;
                    count = count.checked_add(1).ok_or_else(|| {
                        FormatError::InvalidData("snapshot has more than u32::MAX entries".into())
                    })?;
                }
            }
            SnapshotMsg::Finish => {
                finished = true;
                break;
            }
        }
    }

    if !finished {
        // Channel closed without an explicit Finish (shard aborted, cancelled,
        // or panicked). Dropping `writer` invokes `TempGuard` to remove
        // `.snap.tmp` while preserving any existing live `.snap` file intact.
        return Err(FormatError::Io(std::io::Error::new(
            std::io::ErrorKind::BrokenPipe,
            "background snapshot aborted before completion",
        )));
    }

    let final_id = writer.finish()?;
    Ok((count, final_id))
}

impl SnapshottingState {
    fn take_next_batch(&mut self, keyspace: &Keyspace) -> Option<(Vec<SnapEntry>, usize)> {
        if let Some((batch, bytes)) = self.ready_batches.pop_front() {
            self.ready_batch_bytes = self.ready_batch_bytes.saturating_sub(bytes);
            return Some((batch, bytes));
        }

        let limit = BG_SAVE_CHUNK_SIZE.saturating_sub(self.batch.len());
        for _ in 0..limit {
            if self.batch_bytes >= BG_SAVE_BATCH_TARGET_BYTES {
                break;
            }
            let Some(key) = self.unemitted.pop() else {
                break;
            };
            if let Some(ref mut flushed) = self.flushed_entries {
                if let Some(snap) = flushed.take_snap_entry(key, keyspace) {
                    let bytes = snap_entry_bytes(&snap);
                    self.batch.push(snap);
                    self.batch_bytes = self.batch_bytes.saturating_add(bytes);
                }
            } else if let Some((value, expires_at_ms)) = keyspace.get_live_entry_ref(key.as_str()) {
                let snap = to_snap_entry(key.as_str(), value, expires_at_ms);
                let bytes = snap_entry_bytes(&snap);
                self.batch.push(snap);
                self.batch_bytes = self.batch_bytes.saturating_add(bytes);
            }
        }

        if self.unemitted.is_empty() {
            if let Some(old) = self.flushed_entries.take() {
                old.release(keyspace);
            }
        }

        if self.batch.is_empty() {
            None
        } else {
            let batch = std::mem::take(&mut self.batch);
            let bytes = std::mem::take(&mut self.batch_bytes);
            Some((batch, bytes))
        }
    }

    fn push_entry(
        &mut self,
        entry: SnapEntry,
        limits: BgSaveLimits,
        shard_id: u16,
        keyspace: &Keyspace,
    ) {
        let bytes = snap_entry_bytes(&entry);
        self.batch.push(entry);
        self.batch_bytes = self.batch_bytes.saturating_add(bytes);
        let flush_threshold = BG_SAVE_BATCH_TARGET_BYTES.min(limits.max_ready_batch_bytes);
        if self.batch.len() >= BG_SAVE_CHUNK_SIZE
            || self.batch_bytes >= flush_threshold
            || self.ready_batch_bytes.saturating_add(self.batch_bytes)
                > limits.max_ready_batch_bytes
        {
            self.flush_batch(limits, shard_id, keyspace);
        }
    }

    fn flush_batch(&mut self, limits: BgSaveLimits, shard_id: u16, keyspace: &Keyspace) {
        if self.batch.is_empty() {
            return;
        }
        let batch = std::mem::take(&mut self.batch);
        let bytes = std::mem::take(&mut self.batch_bytes);
        if self.ready_batches.is_empty() {
            self.try_send_batch(batch, bytes, false, keyspace);
        } else {
            self.ready_batch_bytes = self.ready_batch_bytes.saturating_add(bytes);
            self.ready_batches.push_back((batch, bytes));
        }

        if !self.writer_failed
            && self.ready_batch_bytes.saturating_add(self.batch_bytes)
                > limits.max_ready_batch_bytes
        {
            self.abort(
                format!(
                    "ERR background snapshot aborted: CoW buffer exceeded memory limit ({} bytes)",
                    limits.max_ready_batch_bytes
                ),
                shard_id,
                keyspace,
            );
        }
    }

    fn try_send_batch(
        &mut self,
        batch: Vec<SnapEntry>,
        bytes: usize,
        requeue_front: bool,
        keyspace: &Keyspace,
    ) {
        let Some(ref tx) = self.writer_tx else {
            return;
        };
        match tx.try_send(SnapshotMsg::Batch(batch)) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(SnapshotMsg::Batch(batch))) => {
                self.ready_batch_bytes = self.ready_batch_bytes.saturating_add(bytes);
                if requeue_front {
                    self.ready_batches.push_front((batch, bytes));
                } else {
                    self.ready_batches.push_back((batch, bytes));
                }
            }
            Err(mpsc::error::TrySendError::Full(SnapshotMsg::Finish)) => {
                unreachable!("sent SnapshotMsg::Batch")
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                self.on_writer_channel_closed(keyspace);
            }
        }
    }

    fn finish_feeding_if_done(&mut self) {
        if self.writer_failed {
            return;
        }
        if self.unemitted.is_empty() && self.batch.is_empty() && self.ready_batches.is_empty() {
            self.try_send_finish();
        }
    }

    fn try_send_finish(&mut self) {
        let Some(ref tx) = self.writer_tx else {
            return;
        };
        match tx.try_send(SnapshotMsg::Finish) {
            Ok(()) => {
                self.finish_pending = false;
                self.writer_tx = None;
            }
            Err(mpsc::error::TrySendError::Full(_)) => {
                // Bounded channel is full; `feed_chunk` will send Finish as soon
                // as `tx.reserve()` wakes with a free slot.
                self.finish_pending = true;
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                self.writer_failed = true;
                self.finish_pending = false;
                self.writer_tx = None;
            }
        }
    }

    fn on_writer_channel_closed(&mut self, keyspace: &Keyspace) {
        self.writer_failed = true;
        self.finish_pending = false;
        self.writer_tx = None;
        self.release_buffers(keyspace);
    }

    fn abort(&mut self, reason: String, shard_id: u16, keyspace: &Keyspace) {
        warn!(shard_id, "{reason}");
        self.aborted_reason = Some(reason);
        self.writer_failed = true;
        self.finish_pending = false;
        // Dropping `writer_tx` without sending `SnapshotMsg::Finish` causes
        // `run_snapshot_writer` to clean up `.snap.tmp` without touching live `.snap`.
        self.writer_tx = None;
        self.release_buffers(keyspace);
    }

    fn release_buffers(&mut self, keyspace: &Keyspace) {
        self.unemitted.clear();
        self.unemitted.shrink_to(0);
        if let Some(old) = self.flushed_entries.take() {
            old.release(keyspace);
        }
        self.batch.clear();
        self.batch.shrink_to(0);
        self.batch_bytes = 0;
        self.ready_batches.clear();
        self.ready_batches.shrink_to(0);
        self.ready_batch_bytes = 0;
        self.post_snapshot_aof.clear();
        self.post_snapshot_aof.shrink_to(0);
        self.post_snapshot_aof_bytes = 0;
    }
}

impl BgSaveState {
    /// Returns `true` if this background snapshot was triggered internally by
    /// encrypted-AOF auto-rekeying rather than a client command.
    #[inline]
    pub(super) fn is_auto_rekey(&self) -> bool {
        self.origin == BgSaveOrigin::AutoRekey
    }

    pub(super) fn set_origin(&mut self, origin: BgSaveOrigin) {
        self.origin = origin;
    }

    pub(super) fn set_done(&mut self, done: Option<oneshot::Sender<Result<(), String>>>) {
        self.done = done;
    }

    pub(super) fn set_require_aof_compaction(&mut self, require: bool) {
        self.require_aof_compaction = require;
    }

    /// Returns `true` while the snapshot phase still requires pre-mutation CoW
    /// hooks on the live keyspace (false after `FLUSHDB` moves entries out,
    /// once all keys are emitted, after abort/failure, or during AOF compaction).
    #[inline]
    pub(super) fn needs_cow(&self) -> bool {
        matches!(
            &self.phase,
            BgSavePhase::Snapshotting(s)
                if !s.writer_failed && s.flushed_entries.is_none() && !s.unemitted.is_empty()
        )
    }

    /// Returns `true` when `FLUSHDB` / `FLUSHDB ASYNC` should move the owned
    /// `EntryMap` out of `Keyspace` into this snapshot rather than clearing it.
    #[inline]
    pub(super) fn needs_flush_take(&self) -> bool {
        self.needs_cow()
    }

    /// Installs the detached `EntryMap` moved out of `Keyspace` by `FLUSHDB` /
    /// `FLUSHDB ASYNC` so remaining unemitted T0 keys drain incrementally
    /// without cloning the entire keyspace.
    pub(super) fn install_flushed_entries(&mut self, entries: impl Into<FlushedEntries>) {
        if let BgSavePhase::Snapshotting(ref mut s) = self.phase {
            if !s.writer_failed && s.flushed_entries.is_none() {
                s.flushed_entries = Some(entries.into());
            }
        }
    }

    /// Pre-mutation CoW hook for a single key.
    ///
    /// If `key` was live at T0 and has not yet been emitted (and entries were
    /// not already detached via `FLUSHDB`), removes it from `unemitted` and
    /// captures its current pre-mutation live entry into the outgoing batch.
    #[inline]
    pub(super) fn capture_key(&mut self, key: &str, keyspace: &Keyspace) {
        let BgSavePhase::Snapshotting(ref mut s) = self.phase else {
            return;
        };
        if s.writer_failed || s.flushed_entries.is_some() || !s.unemitted.swap_remove(key) {
            return;
        }
        if let Some((value, expires_at_ms)) = keyspace.get_live_entry_ref(key) {
            s.push_entry(
                to_snap_entry(key, value, expires_at_ms),
                self.limits,
                self.shard_id,
                keyspace,
            );
        }
        s.finish_feeding_if_done();
    }

    /// Captures a detached entry that was just evicted by LRU during a write.
    pub(super) fn capture_evicted_entry(
        &mut self,
        key: &str,
        value: &Value,
        expires_at_ms: u64,
        keyspace: &Keyspace,
    ) {
        let BgSavePhase::Snapshotting(ref mut s) = self.phase else {
            return;
        };
        if s.writer_failed || s.flushed_entries.is_some() || !s.unemitted.swap_remove(key) {
            return;
        }
        if !crate::time::is_expired(expires_at_ms) {
            s.push_entry(
                to_snap_entry(key, value, expires_at_ms),
                self.limits,
                self.shard_id,
                keyspace,
            );
        }
        s.finish_feeding_if_done();
    }

    /// Cooperatively feeds one batch (up to [`BG_SAVE_CHUNK_SIZE`] entries) to
    /// the background writer when the channel has capacity.
    pub(super) fn feed_chunk(&mut self, keyspace: &Keyspace) {
        let BgSavePhase::Snapshotting(ref mut s) = self.phase else {
            return;
        };
        if s.writer_failed {
            return;
        }
        if s.finish_pending {
            s.try_send_finish();
            return;
        }
        if let Some((batch, bytes)) = s.take_next_batch(keyspace) {
            s.try_send_batch(batch, bytes, true, keyspace);
        }
        s.finish_feeding_if_done();
    }

    /// Called when the writer channel closed early (writer exited with an error).
    pub(super) fn on_writer_channel_closed(&mut self, keyspace: &Keyspace) {
        if let BgSavePhase::Snapshotting(ref mut s) = self.phase {
            s.on_writer_channel_closed(keyspace);
        }
    }

    /// Appends a single AOF record to the active delta buffer (`post_snapshot_aof`
    /// during snapshotting or `tail_aof` during compaction) and returns its
    /// index for rollback if a held blocking-pop delivery is cancelled.
    ///
    /// Returns `None` if buffering is skipped because the memory cap was
    /// exceeded or the snapshot already failed.
    pub(super) fn push_post_aof_record(&mut self, record: AofRecord) -> Option<usize> {
        if self.compaction_skipped {
            return None;
        }
        let rec_bytes = record.estimated_bytes();
        match &mut self.phase {
            BgSavePhase::Snapshotting(s) => {
                if s.writer_failed {
                    return None;
                }
                if self.aof_pre_anchored
                    && s.post_snapshot_aof_bytes.saturating_add(rec_bytes)
                        > self.limits.max_post_aof_bytes
                {
                    warn!(
                        shard_id = self.shard_id,
                        cap_bytes = self.limits.max_post_aof_bytes,
                        "post-snapshot AOF delta exceeded memory cap; skipping AOF compaction (live AOF remains anchored)"
                    );
                    s.post_snapshot_aof.clear();
                    s.post_snapshot_aof.shrink_to(0);
                    s.post_snapshot_aof_bytes = 0;
                    self.compaction_skipped = true;
                    return None;
                }
                let idx = s.post_snapshot_aof.len();
                s.post_snapshot_aof.push(record);
                s.post_snapshot_aof_bytes = s.post_snapshot_aof_bytes.saturating_add(rec_bytes);
                Some(idx)
            }
            BgSavePhase::CompactingAof(c) => {
                if self.aof_pre_anchored
                    && c.tail_aof_bytes.saturating_add(rec_bytes) > self.limits.max_tail_aof_bytes
                {
                    warn!(
                        shard_id = self.shard_id,
                        cap_bytes = self.limits.max_tail_aof_bytes,
                        "AOF compaction tail delta exceeded memory cap; skipping AOF compaction (live AOF remains anchored)"
                    );
                    c.tail_aof.clear();
                    c.tail_aof.shrink_to(0);
                    c.tail_aof_bytes = 0;
                    self.compaction_skipped = true;
                    return None;
                }
                let idx = c.tail_aof.len();
                c.tail_aof.push(record);
                c.tail_aof_bytes = c.tail_aof_bytes.saturating_add(rec_bytes);
                Some(idx)
            }
        }
    }

    /// Appends an iterator of AOF records to the active delta buffer, enforcing
    /// the configured byte cap.
    pub(super) fn extend_post_aof(&mut self, records: impl IntoIterator<Item = AofRecord>) {
        for record in records {
            if self.push_post_aof_record(record).is_none() {
                break;
            }
        }
    }

    /// Removes a rolled-back post-snapshot AOF record by index (must be called
    /// in strictly descending index order when cancelling held deliveries).
    pub(super) fn remove_post_aof_at(&mut self, idx: usize) {
        if self.compaction_skipped {
            return;
        }
        match &mut self.phase {
            BgSavePhase::Snapshotting(s) => {
                if !s.writer_failed && idx < s.post_snapshot_aof.len() {
                    let removed = s.post_snapshot_aof.remove(idx);
                    s.post_snapshot_aof_bytes = s
                        .post_snapshot_aof_bytes
                        .saturating_sub(removed.estimated_bytes());
                }
            }
            BgSavePhase::CompactingAof(c) => {
                if idx < c.tail_aof.len() {
                    let removed = c.tail_aof.remove(idx);
                    c.tail_aof_bytes = c.tail_aof_bytes.saturating_sub(removed.estimated_bytes());
                }
            }
        }
    }

    /// Finishes feeding all remaining entries and completes off-thread AOF
    /// compaction during graceful shard shutdown.
    pub(super) async fn finish_on_shutdown(
        mut self,
        keyspace: &Keyspace,
        mut aof: Option<&mut aof::AofLog>,
        shard_id: u16,
    ) {
        match &mut self.phase {
            BgSavePhase::Snapshotting(s) => {
                if !s.writer_failed {
                    if let Some(tx) = s.writer_tx.take() {
                        while !s.ready_batches.is_empty()
                            || !s.unemitted.is_empty()
                            || !s.batch.is_empty()
                        {
                            if let Some((batch, _)) = s.take_next_batch(keyspace) {
                                if tx.send(SnapshotMsg::Batch(batch)).await.is_err() {
                                    s.on_writer_channel_closed(keyspace);
                                    break;
                                }
                            }
                        }
                        if !s.writer_failed && tx.send(SnapshotMsg::Finish).await.is_err() {
                            s.on_writer_channel_closed(keyspace);
                        }
                        drop(tx);
                    }
                }
                if let Some(old) = s.flushed_entries.take() {
                    old.release(keyspace);
                }
                let result = (&mut s.writer_done).await;
                if let SnapshotPhaseOutcome::Compacting(mut compacting) =
                    on_snapshot_completed(self, result, keyspace, aof.as_deref(), shard_id)
                {
                    let BgSavePhase::CompactingAof(ref mut c) = compacting.phase else {
                        unreachable!("on_snapshot_completed only returns CompactingAof");
                    };
                    let comp_res = (&mut c.compactor_done).await;
                    complete_aof_compaction(compacting, comp_res, aof.as_deref_mut(), shard_id);
                }
            }
            BgSavePhase::CompactingAof(c) => {
                let comp_res = (&mut c.compactor_done).await;
                complete_aof_compaction(self, comp_res, aof, shard_id);
            }
        }
    }
}

/// Awaits the next background snapshot / AOF compaction event.
///
/// Cancel-safe: dropping the returned future when another `select!` branch
/// wins leaves channels and oneshots intact.
pub(super) async fn next_bg_save_event(bg: &mut BgSaveState) -> BgSaveEvent {
    match &mut bg.phase {
        BgSavePhase::Snapshotting(s) => {
            let writer_tx = s.writer_tx.as_ref();
            let writer_done = &mut s.writer_done;

            match writer_tx {
                Some(tx) => {
                    tokio::select! {
                        res = writer_done => BgSaveEvent::SnapshotCompleted(res),
                        permit = tx.reserve() => match permit {
                            Ok(_permit) => BgSaveEvent::ReadyToFeed,
                            Err(_) => BgSaveEvent::WriterChannelClosed,
                        },
                    }
                }
                None => BgSaveEvent::SnapshotCompleted(writer_done.await),
            }
        }
        BgSavePhase::CompactingAof(c) => {
            BgSaveEvent::AofCompactionCompleted((&mut c.compactor_done).await)
        }
    }
}

/// Handles completion of the background snapshot writer (Phase 1 -> Phase 2).
///
/// On writer success with AOF active (and compaction not skipped), spawns the
/// off-thread `spawn_blocking` `.aof.tmp` stager and returns
/// [`SnapshotPhaseOutcome::Compacting`] to continue running in
/// [`BgSavePhase::CompactingAof`]. Otherwise notifies `done` immediately and
/// returns [`SnapshotPhaseOutcome::Finished`].
pub(super) fn on_snapshot_completed(
    bg: BgSaveState,
    result: Result<Result<(u32, u64), FormatError>, oneshot::error::RecvError>,
    keyspace: &Keyspace,
    aof: Option<&aof::AofLog>,
    shard_id: u16,
) -> SnapshotPhaseOutcome {
    let BgSaveState {
        phase,
        snapshot_id,
        aof_pre_anchored,
        compaction_skipped,
        require_aof_compaction,
        limits,
        origin,
        done,
        ..
    } = bg;

    let BgSavePhase::Snapshotting(mut snap) = phase else {
        unreachable!("SnapshotCompleted only arrives during Snapshotting phase");
    };

    if let Some(old) = snap.flushed_entries.take() {
        old.release(keyspace);
    }

    if let Some(reason) = snap.aborted_reason {
        if let Some(tx) = done {
            let _ = tx.send(Err(reason));
        }
        return SnapshotPhaseOutcome::Finished(BgSaveFinished {
            origin,
            succeeded: false,
        });
    }

    let outcome: Result<(), String> = match result {
        Ok(Ok((count, written_snapshot_id))) => {
            debug_assert_eq!(written_snapshot_id, snapshot_id);
            if let Some(aof) = aof {
                if compaction_skipped {
                    if require_aof_compaction {
                        warn!(
                            shard_id,
                            entries = count,
                            "aof rewrite compaction skipped after post-snapshot delta cap"
                        );
                        Err(
                            "ERR aof rewrite skipped: post-snapshot delta exceeded memory cap"
                                .into(),
                        )
                    } else {
                        info!(
                            shard_id,
                            entries = count,
                            "background snapshot written; aof compaction skipped (live aof remains anchored)"
                        );
                        Ok(())
                    }
                } else {
                    let target = aof.rewrite_target();
                    let schema_records = snap.schema_records;
                    let post_snapshot_aof = snap.post_snapshot_aof;
                    let (compactor_tx, compactor_rx) = oneshot::channel();
                    tokio::task::spawn_blocking(move || {
                        let res =
                            target.stage(written_snapshot_id, &schema_records, &post_snapshot_aof);
                        let _ = compactor_tx.send(res);
                    });
                    return SnapshotPhaseOutcome::Compacting(BgSaveState {
                        phase: BgSavePhase::CompactingAof(CompactingAofState {
                            entry_count: count,
                            compactor_done: compactor_rx,
                            tail_aof: Vec::new(),
                            tail_aof_bytes: 0,
                        }),
                        snapshot_id: written_snapshot_id,
                        aof_pre_anchored,
                        compaction_skipped: false,
                        require_aof_compaction,
                        limits,
                        shard_id,
                        origin,
                        done,
                    });
                }
            } else {
                info!(shard_id, entries = count, "background snapshot written");
                Ok(())
            }
        }
        Ok(Err(e)) => {
            warn!(shard_id, "background snapshot failed: {e}");
            Err(format!("ERR snapshot failed: {e}"))
        }
        Err(_) => {
            error!(shard_id, "background snapshot writer task failed");
            Err("ERR background snapshot writer task failed".into())
        }
    };

    let succeeded = outcome.is_ok();
    if let Some(tx) = done {
        let _ = tx.send(outcome);
    }
    SnapshotPhaseOutcome::Finished(BgSaveFinished { origin, succeeded })
}

/// Completes Phase 2 off-thread AOF compaction by installing the staged
/// `.aof.tmp` (plus any small T1->T2 tail delta) atomically over the live AOF.
///
/// If compaction failed (e.g. ENOSPC) or was skipped because `tail_aof` hit
/// its cap, the live AOF is left completely untouched — it was already anchored
/// at `Checkpoint(snapshot_id)` + `schema_records` at T0, so we never append a
/// duplicate checkpoint or duplicate post-T0 records.
pub(super) fn complete_aof_compaction(
    bg: BgSaveState,
    result: Result<Result<StagedAof, FormatError>, oneshot::error::RecvError>,
    aof: Option<&mut aof::AofLog>,
    shard_id: u16,
) -> BgSaveFinished {
    let BgSaveState {
        phase,
        compaction_skipped,
        require_aof_compaction,
        origin,
        done,
        ..
    } = bg;

    let BgSavePhase::CompactingAof(comp) = phase else {
        unreachable!("AofCompactionCompleted only arrives during CompactingAof phase");
    };

    let outcome: Result<(), String> = if compaction_skipped {
        // Dropping `result` removes `.aof.tmp` via `StagedAof`'s `TempGuard`.
        drop(result);
        if require_aof_compaction {
            warn!(
                shard_id,
                entries = comp.entry_count,
                "aof rewrite compaction skipped after tail delta cap"
            );
            Err("ERR aof rewrite skipped: compaction tail exceeded memory cap".into())
        } else {
            info!(
                shard_id,
                entries = comp.entry_count,
                "background snapshot written; aof compaction skipped after tail cap (live aof remains anchored)"
            );
            Ok(())
        }
    } else {
        match result {
            Ok(Ok(staged)) => match aof {
                Some(aof) => match aof.install_staged(staged, &comp.tail_aof) {
                    Ok(()) => {
                        info!(
                            shard_id,
                            entries = comp.entry_count,
                            "background snapshot written"
                        );
                        Ok(())
                    }
                    Err(e) => {
                        warn!(shard_id, "aof truncate failed: {e}");
                        Err(format!("ERR aof truncate failed: {e}"))
                    }
                },
                None => Ok(()),
            },
            Ok(Err(e)) => {
                warn!(shard_id, "aof truncate failed: {e}");
                Err(format!("ERR aof truncate failed: {e}"))
            }
            Err(_) => {
                error!(shard_id, "background aof compaction task failed");
                Err("ERR background aof compaction task failed".into())
            }
        }
    };

    let succeeded = outcome.is_ok();
    if let Some(tx) = done {
        let _ = tx.send(outcome);
    }
    BgSaveFinished { origin, succeeded }
}

/// Per-replica cooperative point-in-time CoW snapshot stream state owned by a
/// shard task. Streams batches of [`SnapEntry`]s over a bounded channel without
/// blocking the shard thread or buffering the entire shard in RAM.
pub(super) struct ReplSyncState {
    unemitted: IndexSet<CompactString, ahash::RandomState>,
    flushed_entries: Option<FlushedEntries>,
    batch: Vec<SnapEntry>,
    batch_bytes: usize,
    ready_batches: VecDeque<(Vec<SnapEntry>, usize)>,
    ready_batch_bytes: usize,
    tx: Option<mpsc::Sender<Result<Option<Vec<SnapEntry>>, String>>>,
    finish_pending: bool,
    max_ready_batch_bytes: usize,
    shard_id: u16,
    done: bool,
}

/// Starts a cooperative point-in-time CoW snapshot stream for full replication
/// sync at settled replication `offset`.
///
/// For an empty shard, enqueues the clean `Ok(None)` sentinel immediately and
/// returns `(None, response)` so the shard tracks zero extra state.
pub(super) fn start_repl_sync(
    keyspace: &Keyspace,
    shard_id: u16,
    offset: u64,
) -> (Option<ReplSyncState>, ShardResponse) {
    let (tx, rx) = mpsc::channel(REPL_SYNC_CHANNEL_CAPACITY);
    let mut unemitted =
        IndexSet::with_capacity_and_hasher(keyspace.len(), ahash::RandomState::default());
    for key in keyspace.iter_live_keys() {
        unemitted.insert(key.clone());
    }

    if unemitted.is_empty() {
        let _ = tx.try_send(Ok(None));
        return (
            None,
            ShardResponse::SnapshotStream {
                shard_id,
                offset,
                rx,
            },
        );
    }

    let max_ready_batch_bytes = BgSaveLimits::for_keyspace(keyspace).max_ready_batch_bytes;
    let state = ReplSyncState {
        unemitted,
        flushed_entries: None,
        batch: Vec::new(),
        batch_bytes: 0,
        ready_batches: VecDeque::new(),
        ready_batch_bytes: 0,
        tx: Some(tx),
        finish_pending: false,
        max_ready_batch_bytes,
        shard_id,
        done: false,
    };
    (
        Some(state),
        ShardResponse::SnapshotStream {
            shard_id,
            offset,
            rx,
        },
    )
}

impl ReplSyncState {
    #[inline]
    pub(super) fn is_done(&self) -> bool {
        self.done
    }

    #[inline]
    pub(super) fn needs_cow(&self) -> bool {
        !self.done && self.flushed_entries.is_none() && !self.unemitted.is_empty()
    }

    #[inline]
    pub(super) fn needs_flush_take(&self) -> bool {
        self.needs_cow()
    }

    pub(super) fn install_flushed_entries(&mut self, entries: FlushedEntries) {
        if !self.done && self.flushed_entries.is_none() {
            self.flushed_entries = Some(entries);
        }
    }

    #[inline]
    pub(super) fn capture_key(&mut self, key: &str, keyspace: &Keyspace) {
        if self.done || self.flushed_entries.is_some() || !self.unemitted.swap_remove(key) {
            return;
        }
        if let Some((value, expires_at_ms)) = keyspace.get_live_entry_ref(key) {
            self.push_entry(to_snap_entry(key, value, expires_at_ms), keyspace);
        }
        self.finish_feeding_if_done(keyspace);
    }

    pub(super) fn capture_evicted_entry(
        &mut self,
        key: &str,
        value: &Value,
        expires_at_ms: u64,
        keyspace: &Keyspace,
    ) {
        if self.done || self.flushed_entries.is_some() || !self.unemitted.swap_remove(key) {
            return;
        }
        if !crate::time::is_expired(expires_at_ms) {
            self.push_entry(to_snap_entry(key, value, expires_at_ms), keyspace);
        }
        self.finish_feeding_if_done(keyspace);
    }

    pub(super) fn feed_chunk(&mut self, keyspace: &Keyspace) {
        if self.done {
            return;
        }
        if self.finish_pending {
            self.try_send_finish(keyspace);
            return;
        }
        if let Some((batch, bytes)) = self.take_next_batch(keyspace) {
            self.try_send_batch(batch, bytes, true, keyspace);
        }
        self.finish_feeding_if_done(keyspace);
    }

    pub(super) fn on_channel_closed(&mut self, keyspace: &Keyspace) {
        self.tx = None;
        self.finish_pending = false;
        self.done = true;
        self.release_buffers(keyspace);
    }

    pub(super) fn abort_on_shutdown(mut self, keyspace: &Keyspace) {
        self.on_channel_closed(keyspace);
    }

    fn take_next_batch(&mut self, keyspace: &Keyspace) -> Option<(Vec<SnapEntry>, usize)> {
        if let Some((batch, bytes)) = self.ready_batches.pop_front() {
            self.ready_batch_bytes = self.ready_batch_bytes.saturating_sub(bytes);
            return Some((batch, bytes));
        }

        let limit = BG_SAVE_CHUNK_SIZE.saturating_sub(self.batch.len());
        for _ in 0..limit {
            if self.batch_bytes >= BG_SAVE_BATCH_TARGET_BYTES {
                break;
            }
            let Some(key) = self.unemitted.pop() else {
                break;
            };
            if let Some(ref mut flushed) = self.flushed_entries {
                if let Some(snap) = flushed.take_snap_entry(key, keyspace) {
                    let bytes = snap_entry_bytes(&snap);
                    self.batch.push(snap);
                    self.batch_bytes = self.batch_bytes.saturating_add(bytes);
                }
            } else if let Some((value, expires_at_ms)) = keyspace.get_live_entry_ref(key.as_str()) {
                let snap = to_snap_entry(key.as_str(), value, expires_at_ms);
                let bytes = snap_entry_bytes(&snap);
                self.batch.push(snap);
                self.batch_bytes = self.batch_bytes.saturating_add(bytes);
            }
        }

        if self.unemitted.is_empty() {
            if let Some(old) = self.flushed_entries.take() {
                old.release(keyspace);
            }
        }

        if self.batch.is_empty() {
            None
        } else {
            let batch = std::mem::take(&mut self.batch);
            let bytes = std::mem::take(&mut self.batch_bytes);
            Some((batch, bytes))
        }
    }

    fn push_entry(&mut self, entry: SnapEntry, keyspace: &Keyspace) {
        let bytes = snap_entry_bytes(&entry);
        self.batch.push(entry);
        self.batch_bytes = self.batch_bytes.saturating_add(bytes);
        let flush_threshold = BG_SAVE_BATCH_TARGET_BYTES.min(self.max_ready_batch_bytes);
        if self.batch.len() >= BG_SAVE_CHUNK_SIZE
            || self.batch_bytes >= flush_threshold
            || self.ready_batch_bytes.saturating_add(self.batch_bytes) > self.max_ready_batch_bytes
        {
            self.flush_batch(keyspace);
        }
    }

    fn flush_batch(&mut self, keyspace: &Keyspace) {
        if self.batch.is_empty() {
            return;
        }
        let batch = std::mem::take(&mut self.batch);
        let bytes = std::mem::take(&mut self.batch_bytes);
        if self.ready_batches.is_empty() {
            self.try_send_batch(batch, bytes, false, keyspace);
        } else {
            self.ready_batch_bytes = self.ready_batch_bytes.saturating_add(bytes);
            self.ready_batches.push_back((batch, bytes));
        }

        if !self.done
            && self.ready_batch_bytes.saturating_add(self.batch_bytes) > self.max_ready_batch_bytes
        {
            self.abort(
                format!(
                    "ERR replication full sync aborted: CoW buffer exceeded memory limit ({} bytes)",
                    self.max_ready_batch_bytes
                ),
                keyspace,
            );
        }
    }

    fn try_send_batch(
        &mut self,
        batch: Vec<SnapEntry>,
        bytes: usize,
        requeue_front: bool,
        keyspace: &Keyspace,
    ) {
        let Some(ref tx) = self.tx else {
            return;
        };
        match tx.try_send(Ok(Some(batch))) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(Ok(Some(batch)))) => {
                self.ready_batch_bytes = self.ready_batch_bytes.saturating_add(bytes);
                if requeue_front {
                    self.ready_batches.push_front((batch, bytes));
                } else {
                    self.ready_batches.push_back((batch, bytes));
                }
            }
            Err(mpsc::error::TrySendError::Full(_)) => unreachable!("sent Ok(Some(batch))"),
            Err(mpsc::error::TrySendError::Closed(_)) => {
                self.on_channel_closed(keyspace);
            }
        }
    }

    fn finish_feeding_if_done(&mut self, keyspace: &Keyspace) {
        if self.done {
            return;
        }
        if self.unemitted.is_empty() && self.batch.is_empty() && self.ready_batches.is_empty() {
            self.try_send_finish(keyspace);
        }
    }

    fn try_send_finish(&mut self, keyspace: &Keyspace) {
        let Some(ref tx) = self.tx else {
            return;
        };
        match tx.try_send(Ok(None)) {
            Ok(()) => {
                self.finish_pending = false;
                self.tx = None;
                self.done = true;
                self.release_buffers(keyspace);
            }
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.finish_pending = true;
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                self.on_channel_closed(keyspace);
            }
        }
    }

    fn abort(&mut self, reason: String, keyspace: &Keyspace) {
        warn!(shard_id = self.shard_id, "{reason}");
        if let Some(tx) = self.tx.take() {
            // Best-effort deliver the error; even if full, dropping `tx`
            // without sending `Ok(None)` makes the receiver detect truncation.
            let _ = tx.try_send(Err(reason));
        }
        self.finish_pending = false;
        self.done = true;
        self.release_buffers(keyspace);
    }

    fn release_buffers(&mut self, keyspace: &Keyspace) {
        self.unemitted.clear();
        self.unemitted.shrink_to(0);
        if let Some(old) = self.flushed_entries.take() {
            old.release(keyspace);
        }
        self.batch.clear();
        self.batch.shrink_to(0);
        self.batch_bytes = 0;
        self.ready_batches.clear();
        self.ready_batches.shrink_to(0);
        self.ready_batch_bytes = 0;
    }
}

/// Awaits channel capacity (or closure) on any active replication full-sync
/// stream. Cancel-safe: dropping the returned future releases any reserved
/// waiter cleanly without losing messages.
pub(super) async fn next_repl_sync_ready(syncs: &mut [ReplSyncState]) -> (usize, bool) {
    if let [sync] = syncs {
        return match sync.tx.as_ref() {
            Some(tx) => (0, tx.reserve().await.is_ok()),
            None => std::future::pending().await,
        };
    }

    let mut futs: Vec<_> = syncs
        .iter()
        .enumerate()
        .filter_map(|(idx, sync)| {
            let tx = sync.tx.as_ref()?.clone();
            Some((idx, Box::pin(tx.reserve_owned())))
        })
        .collect();
    if futs.is_empty() {
        return std::future::pending().await;
    }

    std::future::poll_fn(|cx| {
        for (idx, fut) in &mut futs {
            if let Poll::Ready(res) = fut.as_mut().poll(cx) {
                return Poll::Ready((*idx, res.is_ok()));
            }
        }
        Poll::Pending
    })
    .await
}

/// Converts an owned keyspace [`Entry`] into a [`SnapEntry`] without cloning
/// `String` or `Proto` payloads, deferring drops of large replaced collections.
fn into_snap_entry(key: String, entry: Entry, keyspace: &Keyspace) -> SnapEntry {
    let expires_at_ms = crate::time::monotonic_to_unix_ms(entry.expires_at_ms)
        .map(|ms| ms.max(1))
        .unwrap_or(0);
    let value = match entry.value {
        Value::String(data) => SnapValue::String(data),
        #[cfg(feature = "protobuf")]
        Value::Proto { type_name, data } => SnapValue::Proto { type_name, data },
        other => {
            let snap = value_to_snap(&other);
            keyspace.defer_drop_value(other);
            snap
        }
    };
    SnapEntry {
        key,
        value,
        expires_at_ms,
    }
}

/// Builds a [`SnapEntry`] from a live keyspace entry, converting its monotonic
/// deadline directly to a Unix millisecond timestamp so snapshot duration is
/// never double-subtracted from TTLs.
fn to_snap_entry(key: &str, value: &Value, expires_at_ms: u64) -> SnapEntry {
    SnapEntry {
        key: key.to_owned(),
        value: value_to_snap(value),
        expires_at_ms: crate::time::monotonic_to_unix_ms(expires_at_ms)
            .map(|ms| ms.max(1))
            .unwrap_or(0),
    }
}

/// Converts a [`Value`] reference to a [`SnapValue`] for serialization.
pub(super) fn value_to_snap(value: &Value) -> SnapValue {
    match value {
        Value::String(data) => SnapValue::String(data.clone()),
        Value::List(list) => SnapValue::List(list.as_deque().clone()),
        Value::SortedSet(ss) => {
            let members: Vec<(f64, String)> = ss
                .iter()
                .map(|(member, score)| (score, member.to_owned()))
                .collect();
            SnapValue::SortedSet(members)
        }
        Value::Hash(hash) => SnapValue::Hash(hash.to_hash_map()),
        Value::Set(set) => SnapValue::Set(set.iter().cloned().collect()),
        #[cfg(feature = "vector")]
        Value::Vector(ref vs) => {
            let mut elements = Vec::with_capacity(vs.len());
            for name in vs.elements() {
                if let Some(vec) = vs.get(name) {
                    elements.push((name.to_owned(), vec));
                }
            }
            SnapValue::Vector {
                metric: vs.metric().into(),
                quantization: vs.quantization().into(),
                connectivity: vs.connectivity() as u32,
                expansion_add: vs.expansion_add() as u32,
                dim: vs.dim() as u32,
                elements,
            }
        }
        #[cfg(feature = "protobuf")]
        Value::Proto { type_name, data } => SnapValue::Proto {
            type_name: type_name.clone(),
            data: data.clone(),
        },
        Value::HyperLogLog(hll) => SnapValue::HyperLogLog(hll.to_dense_bytes()),
    }
}

/// Converts a [`SnapValue`] into a [`Value`] for insertion into the keyspace.
///
/// Propagates errors (such as corrupted vector dimensions or index failures)
/// instead of silently dropping elements or substituting empty values.
pub(super) fn snap_to_value(snap: SnapValue) -> Result<Value, FormatError> {
    Ok(match snap {
        SnapValue::String(data) => Value::String(data),
        SnapValue::List(deque) => Value::List(deque.into_iter().collect()),
        SnapValue::SortedSet(members) => {
            let mut ss = crate::types::sorted_set::SortedSet::new();
            for (score, member) in members {
                if score.is_nan() {
                    return Err(FormatError::InvalidData("sorted set score is NaN".into()));
                }
                ss.add(&member, score);
            }
            Value::SortedSet(Box::new(ss))
        }
        SnapValue::Hash(map) => Value::Hash(Box::new(crate::types::hash::HashValue::from(map))),
        SnapValue::Set(set) => Value::Set(Box::new(set.into_iter().collect())),
        #[cfg(feature = "vector")]
        SnapValue::Vector {
            metric,
            quantization,
            connectivity,
            expansion_add,
            dim,
            elements,
        } => {
            use crate::types::vector::{VectorIndexConfig, VectorSet};
            if dim == 0 {
                return Err(FormatError::InvalidData(
                    "vector dimension must be non-zero".into(),
                ));
            }
            if elements.is_empty() {
                return Err(FormatError::InvalidData(
                    "vector set cannot be empty".into(),
                ));
            }
            let config =
                VectorIndexConfig::from_raw(metric, quantization, connectivity, expansion_add);
            let mut vs =
                VectorSet::with_capacity(dim as usize, config, elements.len()).map_err(|e| {
                    FormatError::InvalidData(format!("failed to create vector set: {e}"))
                })?;
            for (name, vec) in elements {
                vs.add(&name, &vec).map_err(|e| {
                    FormatError::InvalidData(format!("failed to restore vector '{name}': {e}"))
                })?;
            }
            Value::Vector(Box::new(vs))
        }
        #[cfg(feature = "protobuf")]
        SnapValue::Proto { type_name, data } => Value::Proto { type_name, data },
        SnapValue::HyperLogLog(data) => {
            let hll = crate::types::hyperloglog::HyperLogLog::from_dense_bytes(&data)
                .map_err(|e| FormatError::InvalidData(e.to_string()))?;
            Value::HyperLogLog(Box::new(hll))
        }
    })
}

/// Iterates the keyspace and writes all live entries to a snapshot file.
/// Returns the number of entries written and the snapshot's random 64-bit ID.
pub(super) fn write_snapshot(
    keyspace: &Keyspace,
    path: &Path,
    shard_id: u16,
    #[cfg(feature = "encryption")] encryption_key: Option<
        &ember_persistence::encryption::EncryptionKey,
    >,
) -> Result<(u32, u64), FormatError> {
    let mut writer = create_snapshot_writer_with_id(
        path,
        shard_id,
        snapshot::generate_snapshot_id(),
        #[cfg(feature = "encryption")]
        encryption_key,
    )?;

    let mut count = 0u32;
    for (key, value, expires_at_ms) in keyspace.iter_live_entries() {
        writer.write_entry(&to_snap_entry(key, value, expires_at_ms))?;
        count += 1;
    }

    let snapshot_id = writer.finish()?;
    Ok((count, snapshot_id))
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use ember_persistence::aof::{AofWriter, FsyncPolicy};
    use tokio::task::JoinHandle;

    use super::*;
    use crate::error::ShardError;
    use crate::keyspace::{SetCondition, ShardConfig};
    use crate::shard::{
        prepare_shard, run_prepared, PopWaiter, ShardHandle, ShardInit, ShardRequest,
    };

    /// A spawned shard paired with its task handle so shutdown waits
    /// deterministically for the final AOF sync without arbitrary sleeps.
    struct RunningShard {
        handle: ShardHandle,
        task: JoinHandle<()>,
    }

    impl RunningShard {
        fn start(config: ShardConfig, pcfg: ShardPersistenceConfig) -> Self {
            let mut init = ShardInit::for_test(16, config);
            init.persistence = Some(pcfg);
            let (handle, prepared) = prepare_shard(init);
            let task = tokio::spawn(run_prepared(prepared));
            Self { handle, task }
        }

        fn start_persistent(dir: &Path, config: ShardConfig) -> Self {
            let pcfg = ShardPersistenceConfig {
                data_dir: dir.to_owned(),
                append_only: true,
                fsync_policy: FsyncPolicy::Always,
                #[cfg(feature = "encryption")]
                encryption_key: None,
            };
            Self::start(config, pcfg)
        }

        async fn shutdown(self) {
            drop(self.handle);
            self.task.await.unwrap();
        }
    }

    /// Writes `records` as shard 0's AOF in `dir` and recovers a keyspace from it.
    fn recover_from(dir: &Path, records: &[AofRecord], mut ks: Keyspace) -> (Keyspace, bool) {
        let mut writer = AofWriter::open(ember_persistence::aof::aof_path(dir, 0)).unwrap();
        for record in records {
            writer.write_record(record).unwrap();
        }
        writer.sync().unwrap();
        let pcfg = ShardPersistenceConfig {
            data_dir: dir.to_path_buf(),
            append_only: true,
            fsync_policy: FsyncPolicy::No,
            #[cfg(feature = "encryption")]
            encryption_key: None,
        };
        let stale = recover(
            &mut ks,
            &pcfg,
            0,
            #[cfg(feature = "protobuf")]
            None,
        )
        .unwrap()
        .stale_aof;
        (ks, stale)
    }

    fn set(key: &str, value: &str) -> AofRecord {
        AofRecord::Set {
            key: key.into(),
            value: Bytes::copy_from_slice(value.as_bytes()),
            expire_ms: -1,
        }
    }

    fn get_string(ks: &mut Keyspace, key: &str) -> Option<Bytes> {
        match ks.get(key).unwrap() {
            Some(Value::String(data)) => Some(data),
            _ => None,
        }
    }

    async fn get(handle: &ShardHandle, key: &str) -> Option<Bytes> {
        match handle
            .send(ShardRequest::Get { key: key.into() })
            .await
            .unwrap()
        {
            ShardResponse::Value(Some(Value::String(data))) => Some(data),
            ShardResponse::Value(None) => None,
            other => panic!("unexpected GET response {other:?}"),
        }
    }

    async fn restart(dir: &Path, shard: RunningShard) -> RunningShard {
        shard.shutdown().await;
        RunningShard::start_persistent(dir, ShardConfig::default())
    }

    fn read_files(dir: &Path) -> Vec<(std::path::PathBuf, Vec<u8>)> {
        let mut files: Vec<_> = std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| {
                let path = entry.unwrap().path();
                let bytes = std::fs::read(&path).unwrap();
                (path, bytes)
            })
            .collect();
        files.sort();
        files
    }

    #[test]
    fn replay_runs_each_command() {
        let dir = tempfile::tempdir().unwrap();
        let records = [
            set("n", "10"),
            AofRecord::Incr { key: "n".into() },
            AofRecord::LPush {
                key: "l".into(),
                values: vec![Bytes::from("a"), Bytes::from("b")],
            },
            AofRecord::Append {
                key: "n".into(),
                value: Bytes::from("!"),
            },
        ];
        let (mut ks, stale) = recover_from(dir.path(), &records, Keyspace::new());
        assert!(!stale);
        assert_eq!(get_string(&mut ks, "n"), Some(Bytes::from("11!")));
        assert_eq!(ks.llen("l").unwrap(), 2);
    }

    #[test]
    fn replay_applies_flush_and_passed_deadlines() {
        let dir = tempfile::tempdir().unwrap();
        let records = [
            set("a", "1"),
            AofRecord::FlushAll,
            set("b", "2"),
            AofRecord::SetExpireAt {
                key: "gone".into(),
                value: Bytes::from("x"),
                timestamp_ms: 1,
            },
        ];
        let (mut ks, _) = recover_from(dir.path(), &records, Keyspace::new());
        assert_eq!(get_string(&mut ks, "a"), None);
        assert_eq!(get_string(&mut ks, "b"), Some(Bytes::from("2")));
        assert_eq!(get_string(&mut ks, "gone"), None);
    }

    #[test]
    fn replay_keeps_keys_whose_first_ttl_passed_but_was_changed_later() {
        let dir = tempfile::tempdir().unwrap();
        let expired = |key: &str| AofRecord::SetExpireAt {
            key: key.into(),
            value: Bytes::from("v"),
            timestamp_ms: 1,
        };
        let later = ember_persistence::aof::unix_now_ms() + 60_000;
        let records = [
            expired("sliding"),
            AofRecord::Pexpireat {
                key: "sliding".into(),
                timestamp_ms: later,
            },
            expired("persisted"),
            AofRecord::Persist {
                key: "persisted".into(),
            },
            expired("old"),
            AofRecord::Rename {
                key: "old".into(),
                newkey: "renamed".into(),
            },
            AofRecord::Pexpireat {
                key: "renamed".into(),
                timestamp_ms: later,
            },
            expired("gone"),
        ];
        let (mut ks, _) = recover_from(dir.path(), &records, Keyspace::new());
        for key in ["sliding", "persisted", "renamed"] {
            assert_eq!(get_string(&mut ks, key), Some(Bytes::from("v")), "{key}");
        }
        assert_eq!(ks.len(), 3, "the expired keys are removed after replay");
    }

    #[test]
    fn replay_skips_records_over_the_size_limits() {
        let dir = tempfile::tempdir().unwrap();
        let records = [
            AofRecord::SetRange {
                key: "s".into(),
                offset: usize::MAX,
                value: Bytes::from("x"),
            },
            AofRecord::SetBit {
                key: "b".into(),
                offset: u64::MAX,
                value: 1,
            },
            set("after", "1"),
        ];
        let (mut ks, _) = recover_from(dir.path(), &records, Keyspace::new());
        assert_eq!(get_string(&mut ks, "s"), None);
        assert_eq!(get_string(&mut ks, "after"), Some(Bytes::from("1")));
    }

    #[test]
    fn replay_ignores_the_memory_limit_and_restores_it() {
        let dir = tempfile::tempdir().unwrap();
        let records: Vec<AofRecord> = (0..100).map(|i| set(&format!("k{i}"), "value")).collect();
        let config = ShardConfig {
            max_memory: Some(1024),
            eviction_policy: EvictionPolicy::AllKeysLru,
            ..ShardConfig::default()
        };
        let (ks, _) = recover_from(dir.path(), &records, Keyspace::with_config(config));
        assert_eq!(ks.len(), 100);
        assert_eq!(ks.memory_config(), (Some(1024), EvictionPolicy::AllKeysLru));
    }

    #[cfg(feature = "vector")]
    #[test]
    fn snap_to_value_respects_serialized_dim_and_rejects_corrupt_vectors() {
        // Mismatched element vector length vs serialized dim must error, not silently drop.
        let bad_elem = SnapValue::Vector {
            metric: 0,
            quantization: 0,
            connectivity: 16,
            expansion_add: 64,
            dim: 3,
            elements: vec![("a".into(), vec![1.0, 2.0])],
        };
        assert!(snap_to_value(bad_elem).is_err());

        // Zero dim with empty elements must error instead of substituting Value::String("").
        let bad_dim = SnapValue::Vector {
            metric: 0,
            quantization: 0,
            connectivity: 16,
            expansion_add: 64,
            dim: 0,
            elements: vec![],
        };
        assert!(snap_to_value(bad_dim).is_err());

        // Empty vector set must be rejected even with a valid dim.
        let empty_valid = SnapValue::Vector {
            metric: 0,
            quantization: 0,
            connectivity: 16,
            expansion_add: 64,
            dim: 4,
            elements: vec![],
        };
        assert!(snap_to_value(empty_valid).is_err());

        // Non-empty valid vector set preserves its dim and elements.
        let non_empty = SnapValue::Vector {
            metric: 0,
            quantization: 0,
            connectivity: 16,
            expansion_add: 64,
            dim: 4,
            elements: vec![("v1".into(), vec![1.0, 2.0, 3.0, 4.0])],
        };
        match snap_to_value(non_empty).unwrap() {
            Value::Vector(vs) => {
                assert_eq!(vs.dim(), 4);
                assert_eq!(vs.len(), 1);
            }
            other => panic!("expected Value::Vector, got {other:?}"),
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_shard_whose_aof_cannot_open_does_not_start() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o500)).unwrap();
        if std::fs::write(dir.path().join("probe"), b"").is_ok() {
            return; // running as root, which ignores permissions
        }
        let pcfg = ShardPersistenceConfig {
            data_dir: dir.path().to_owned(),
            append_only: true,
            fsync_policy: FsyncPolicy::EverySec,
            #[cfg(feature = "encryption")]
            encryption_key: None,
        };
        let shard = RunningShard::start(ShardConfig::default(), pcfg);
        assert!(shard.handle.send(ShardRequest::DbSize).await.is_err());
        shard.shutdown().await;
    }

    #[tokio::test]
    async fn shard_with_persistence_snapshot_and_recovery() {
        let dir = tempfile::tempdir().unwrap();
        let shard = RunningShard::start_persistent(dir.path(), ShardConfig::default());

        shard
            .handle
            .send(ShardRequest::Set {
                key: "a".into(),
                value: Bytes::from("1"),
                expire: None,
                condition: SetCondition::Always,
            })
            .await
            .unwrap();
        shard
            .handle
            .send(ShardRequest::Set {
                key: "b".into(),
                value: Bytes::from("2"),
                expire: Some(Duration::from_secs(300)),
                condition: SetCondition::Always,
            })
            .await
            .unwrap();
        shard.handle.send(ShardRequest::Snapshot).await.unwrap();
        shard
            .handle
            .send(ShardRequest::Set {
                key: "c".into(),
                value: Bytes::from("3"),
                expire: None,
                condition: SetCondition::Always,
            })
            .await
            .unwrap();

        let shard = restart(dir.path(), shard).await;
        assert_eq!(get(&shard.handle, "a").await, Some(Bytes::from("1")));
        assert!(matches!(
            shard
                .handle
                .send(ShardRequest::Get { key: "b".into() })
                .await
                .unwrap(),
            ShardResponse::Value(Some(_))
        ));
        assert_eq!(get(&shard.handle, "c").await, Some(Bytes::from("3")));
        shard.shutdown().await;
    }

    #[tokio::test]
    async fn snapshot_truncates_the_aof_so_recovery_does_not_apply_writes_twice() {
        let dir = tempfile::tempdir().unwrap();
        let shard = RunningShard::start_persistent(dir.path(), ShardConfig::default());
        for _ in 0..3 {
            shard
                .handle
                .send(ShardRequest::Incr { key: "n".into() })
                .await
                .unwrap();
        }
        let resp = shard.handle.send(ShardRequest::Snapshot).await.unwrap();
        assert!(matches!(resp, ShardResponse::Ok));
        shard
            .handle
            .send(ShardRequest::Incr { key: "n".into() })
            .await
            .unwrap();

        let shard = restart(dir.path(), shard).await;
        assert_eq!(get(&shard.handle, "n").await, Some(Bytes::from("4")));
        shard.shutdown().await;
    }

    #[tokio::test]
    async fn flushdb_survives_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let shard = RunningShard::start_persistent(dir.path(), ShardConfig::default());
        shard
            .handle
            .send(ShardRequest::Set {
                key: "a".into(),
                value: Bytes::from("1"),
                expire: None,
                condition: SetCondition::Always,
            })
            .await
            .unwrap();
        shard.handle.send(ShardRequest::FlushDb).await.unwrap();

        let shard = restart(dir.path(), shard).await;
        assert_eq!(get(&shard.handle, "a").await, None);
        shard.shutdown().await;
    }

    #[tokio::test]
    async fn pop_by_a_woken_blpop_is_logged_after_the_push() {
        let dir = tempfile::tempdir().unwrap();
        let shard = RunningShard::start_persistent(dir.path(), ShardConfig::default());

        let (waiter, mut rx) = PopWaiter::new();
        let reg = shard
            .handle
            .dispatch(ShardRequest::BLPop {
                key: "q".into(),
                waiter,
            })
            .await
            .unwrap();
        assert!(reg.await.is_err());

        shard
            .handle
            .send(ShardRequest::LPush {
                key: "q".into(),
                values: vec![Bytes::from("job")],
            })
            .await
            .unwrap();
        let popped = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("timed out waiting for BLPOP")
            .unwrap()
            .unwrap();
        assert_eq!(popped.1, Bytes::from("job"));

        let shard = restart(dir.path(), shard).await;
        let resp = shard
            .handle
            .send(ShardRequest::Exists { key: "q".into() })
            .await
            .unwrap();
        assert!(matches!(resp, ShardResponse::Bool(false)));
        shard.shutdown().await;
    }

    #[tokio::test]
    async fn an_aof_left_untruncated_after_a_snapshot_is_not_replayed_twice() {
        let dir = tempfile::tempdir().unwrap();
        let shard = RunningShard::start_persistent(dir.path(), ShardConfig::default());
        let incr = || ShardRequest::Incr { key: "n".into() };
        assert!(matches!(
            shard.handle.send(incr()).await.unwrap(),
            ShardResponse::Integer(1)
        ));

        let aof_path = ember_persistence::aof::aof_path(dir.path(), 0);
        let before = std::fs::read(&aof_path).unwrap();
        assert!(matches!(
            shard.handle.send(ShardRequest::Snapshot).await.unwrap(),
            ShardResponse::Ok
        ));
        shard.shutdown().await;
        std::fs::write(&aof_path, before).unwrap();

        let shard = RunningShard::start_persistent(dir.path(), ShardConfig::default());
        assert_eq!(get(&shard.handle, "n").await, Some(Bytes::from("1")));
        shard.shutdown().await;
    }

    #[tokio::test]
    async fn stale_aof_does_not_rewrite_when_append_only_is_disabled() {
        let dir = tempfile::tempdir().unwrap();
        let shard = RunningShard::start_persistent(dir.path(), ShardConfig::default());
        shard
            .handle
            .send(ShardRequest::Incr { key: "n".into() })
            .await
            .unwrap();
        let aof_path = ember_persistence::aof::aof_path(dir.path(), 0);
        let before_aof = std::fs::read(&aof_path).unwrap();
        shard.handle.send(ShardRequest::Snapshot).await.unwrap();
        shard.shutdown().await;

        // Restore stale pre-snapshot AOF and record snapshot bytes before restarting
        // with append_only = false.
        std::fs::write(&aof_path, &before_aof).unwrap();
        let snap_path = ember_persistence::snapshot::snapshot_path(dir.path(), 0);
        let snap_before = std::fs::read(&snap_path).unwrap();

        let pcfg = ShardPersistenceConfig {
            data_dir: dir.path().to_owned(),
            append_only: false,
            fsync_policy: FsyncPolicy::No,
            #[cfg(feature = "encryption")]
            encryption_key: None,
        };
        let shard = RunningShard::start(ShardConfig::default(), pcfg);
        assert_eq!(get(&shard.handle, "n").await, Some(Bytes::from("1")));
        shard.shutdown().await;

        // Neither the snapshot nor the AOF should have been rewritten.
        assert_eq!(std::fs::read(&snap_path).unwrap(), snap_before);
        assert_eq!(std::fs::read(&aof_path).unwrap(), before_aof);
    }

    #[tokio::test]
    async fn evicted_keys_stay_gone_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let config = ShardConfig {
            max_memory: Some(8 * 1024),
            eviction_policy: EvictionPolicy::AllKeysLru,
            ..ShardConfig::default()
        };
        let shard = RunningShard::start_persistent(dir.path(), config.clone());
        for i in 0..20 {
            let resp = shard
                .handle
                .send(ShardRequest::Set {
                    key: format!("k{i}"),
                    value: Bytes::from(vec![b'x'; 1024]),
                    expire: None,
                    condition: SetCondition::Always,
                })
                .await
                .unwrap();
            assert!(matches!(resp, ShardResponse::Ok), "{resp:?}");
        }
        let ShardResponse::Len(kept) = shard.handle.send(ShardRequest::DbSize).await.unwrap()
        else {
            panic!("expected Len");
        };
        assert!(kept < 20, "nothing was evicted");

        shard.shutdown().await;
        let shard = RunningShard::start_persistent(dir.path(), config);
        let resp = shard.handle.send(ShardRequest::DbSize).await.unwrap();
        assert!(
            matches!(resp, ShardResponse::Len(n) if n == kept),
            "{resp:?}"
        );
        shard.shutdown().await;
    }

    #[tokio::test]
    async fn unreadable_snapshot_stops_the_shard_and_leaves_the_files() {
        let dir = tempfile::tempdir().unwrap();
        let shard = RunningShard::start_persistent(dir.path(), ShardConfig::default());
        shard
            .handle
            .send(ShardRequest::Incr { key: "n".into() })
            .await
            .unwrap();
        shard.shutdown().await;

        let snap = ember_persistence::snapshot::snapshot_path(dir.path(), 0);
        std::fs::write(&snap, b"garbage").unwrap();
        let before = read_files(dir.path());

        let shard = RunningShard::start_persistent(dir.path(), ShardConfig::default());
        let resp = shard.handle.send(ShardRequest::DbSize).await;
        assert!(matches!(resp, Err(ShardError::Unavailable)), "{resp:?}");
        shard.shutdown().await;
        assert_eq!(read_files(dir.path()), before);
    }

    #[cfg(feature = "encryption")]
    #[tokio::test]
    async fn encrypted_files_survive_a_start_without_the_key() {
        use ember_persistence::encryption::EncryptionKey;

        let dir = tempfile::tempdir().unwrap();
        let start = |encryption_key: Option<EncryptionKey>| {
            let pcfg = ShardPersistenceConfig {
                data_dir: dir.path().to_owned(),
                append_only: true,
                fsync_policy: FsyncPolicy::Always,
                encryption_key,
            };
            RunningShard::start(ShardConfig::default(), pcfg)
        };
        let key = EncryptionKey::from_bytes([7; 32]);

        let shard = start(Some(key.clone()));
        shard
            .handle
            .send(ShardRequest::Incr {
                key: "saved".into(),
            })
            .await
            .unwrap();
        shard.handle.send(ShardRequest::Snapshot).await.unwrap();
        shard
            .handle
            .send(ShardRequest::Incr {
                key: "logged".into(),
            })
            .await
            .unwrap();
        shard.shutdown().await;
        let before = read_files(dir.path());

        for wrong in [None, Some(EncryptionKey::from_bytes([8; 32]))] {
            let shard = start(wrong);
            let resp = shard.handle.send(ShardRequest::DbSize).await;
            assert!(matches!(resp, Err(ShardError::Unavailable)), "{resp:?}");
            shard.shutdown().await;
            assert_eq!(read_files(dir.path()), before);
        }

        let shard = start(Some(key));
        assert_eq!(get(&shard.handle, "saved").await, Some(Bytes::from("1")));
        assert_eq!(get(&shard.handle, "logged").await, Some(Bytes::from("1")));
        shard.shutdown().await;
    }

    #[cfg(feature = "encryption")]
    #[tokio::test]
    async fn a_key_refuses_plaintext_files() {
        use ember_persistence::encryption::EncryptionKey;

        let dir = tempfile::tempdir().unwrap();
        let start = |encryption_key: Option<EncryptionKey>| {
            let pcfg = ShardPersistenceConfig {
                data_dir: dir.path().to_owned(),
                append_only: true,
                fsync_policy: FsyncPolicy::Always,
                encryption_key,
            };
            RunningShard::start(ShardConfig::default(), pcfg)
        };
        let key = EncryptionKey::from_bytes([7; 32]);

        let shard = start(None);
        shard
            .handle
            .send(ShardRequest::Set {
                key: "plain".into(),
                value: Bytes::from("v"),
                expire: None,
                condition: SetCondition::Always,
            })
            .await
            .unwrap();
        shard.shutdown().await;
        let before = read_files(dir.path());

        let shard = start(Some(key));
        let resp = shard.handle.send(ShardRequest::DbSize).await;
        assert!(matches!(resp, Err(ShardError::Unavailable)), "{resp:?}");
        shard.shutdown().await;
        assert_eq!(read_files(dir.path()), before);
    }

    /// Reads every entry from shard 0's snapshot file and asserts there are no
    /// duplicate keys.
    fn read_snapshot_map(
        dir: &Path,
        #[cfg(feature = "encryption")] key: Option<&ember_persistence::encryption::EncryptionKey>,
    ) -> std::collections::HashMap<String, SnapValue> {
        let path = snapshot::snapshot_path(dir, 0);
        #[cfg(feature = "encryption")]
        let mut reader = match key {
            Some(k) => snapshot::SnapshotReader::open_encrypted(&path, k).unwrap(),
            None => snapshot::SnapshotReader::open(&path).unwrap(),
        };
        #[cfg(not(feature = "encryption"))]
        let mut reader = snapshot::SnapshotReader::open(&path).unwrap();

        let mut map = std::collections::HashMap::new();
        while let Some(entry) = reader.read_entry().unwrap() {
            let prev = map.insert(entry.key.clone(), entry.value);
            assert!(prev.is_none(), "duplicate key {} in snapshot", entry.key);
        }
        reader.verify_footer().unwrap();
        map
    }

    async fn run_bg_save_concurrent_mutations_scenario(
        append_only: bool,
        #[cfg(feature = "encryption")] encryption_key: Option<
            ember_persistence::encryption::EncryptionKey,
        >,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let make_pcfg = || ShardPersistenceConfig {
            data_dir: dir.path().to_owned(),
            append_only,
            fsync_policy: FsyncPolicy::Always,
            #[cfg(feature = "encryption")]
            encryption_key: encryption_key.clone(),
        };

        let shard = RunningShard::start(ShardConfig::default(), make_pcfg());

        // Populate >1000 keys so chunked draining spans multiple 256-key chunks.
        const INITIAL_STRINGS: usize = 1200;
        for i in 0..INITIAL_STRINGS {
            shard
                .handle
                .send(ShardRequest::Set {
                    key: format!("s:{i}"),
                    value: Bytes::from(format!("v0:{i}")),
                    expire: None,
                    condition: SetCondition::Always,
                })
                .await
                .unwrap();
        }
        shard
            .handle
            .send(ShardRequest::Set {
                key: "counter".into(),
                value: Bytes::from("10"),
                expire: None,
                condition: SetCondition::Always,
            })
            .await
            .unwrap();
        shard
            .handle
            .send(ShardRequest::HSet {
                key: "myhash".into(),
                fields: vec![("f1".into(), Bytes::from("orig"))],
            })
            .await
            .unwrap();
        shard
            .handle
            .send(ShardRequest::LPush {
                key: "mylist".into(),
                values: vec![Bytes::from("init")],
            })
            .await
            .unwrap();
        shard
            .handle
            .send(ShardRequest::LPush {
                key: "bpop_list".into(),
                values: vec![Bytes::from("first"), Bytes::from("second")],
            })
            .await
            .unwrap();
        shard
            .handle
            .send(ShardRequest::Set {
                key: "rename_src".into(),
                value: Bytes::from("src_val"),
                expire: None,
                condition: SetCondition::Always,
            })
            .await
            .unwrap();
        shard
            .handle
            .send(ShardRequest::Set {
                key: "rename_dst".into(),
                value: Bytes::from("dst_old"),
                expire: None,
                condition: SetCondition::Always,
            })
            .await
            .unwrap();

        // Pipeline StartBackgroundSnapshot followed immediately in the SAME
        // batch by a duplicate StartBackgroundSnapshot, a sync Snapshot, and
        // mutations of every type so all mutations deterministically hit the
        // pre-mutation CoW path while the background save is active!
        let (done_tx, done_rx) = oneshot::channel();
        let (blpop_waiter, mut blpop_rx) = PopWaiter::new();
        let mut batch = vec![
            ShardRequest::StartBackgroundSnapshot {
                done: Some(done_tx),
            },
            ShardRequest::StartBackgroundSnapshot { done: None },
            ShardRequest::Snapshot,
            // Overwrite strings, delete strings, increment counter, mutate hash/list/rename/blpop
            ShardRequest::Incr {
                key: "counter".into(),
            },
            ShardRequest::Incr {
                key: "counter".into(),
            },
            ShardRequest::HSet {
                key: "myhash".into(),
                fields: vec![
                    ("f1".into(), Bytes::from("updated")),
                    ("f2".into(), Bytes::from("added")),
                ],
            },
            ShardRequest::LPush {
                key: "mylist".into(),
                values: vec![Bytes::from("pushed")],
            },
            ShardRequest::BLPop {
                key: "bpop_list".into(),
                waiter: blpop_waiter,
            },
            ShardRequest::Rename {
                key: "rename_src".into(),
                newkey: "rename_dst".into(),
            },
            ShardRequest::Set {
                key: "post_only".into(),
                value: Bytes::from("after_t0"),
                expire: None,
                condition: SetCondition::Always,
            },
        ];
        for i in 0..300 {
            batch.push(ShardRequest::Set {
                key: format!("s:{i}"),
                value: Bytes::from(format!("v1:{i}")),
                expire: None,
                condition: SetCondition::Always,
            });
        }
        for i in 300..600 {
            batch.push(ShardRequest::Del {
                key: format!("s:{i}"),
            });
        }

        let rxs = shard.handle.dispatch_batch(batch).await.unwrap();
        let mut responses = Vec::with_capacity(rxs.len());
        for rx in rxs {
            responses.push(rx.await.unwrap());
        }
        assert!(matches!(responses[0], ShardResponse::Ok));
        assert!(matches!(
            responses[1],
            ShardResponse::Err(ref msg) if msg.contains("already in progress")
        ));
        assert!(matches!(
            responses[2],
            ShardResponse::Err(ref msg) if msg.contains("already in progress")
        ));
        let popped = blpop_rx.recv().await.unwrap().unwrap();
        assert_eq!(popped.0, "bpop_list");
        assert_eq!(popped.1, Bytes::from("second"));

        // Send more post-T0 writes across multiple turns while background writer finishes.
        for i in 600..700 {
            shard
                .handle
                .send(ShardRequest::Set {
                    key: format!("s:{i}"),
                    value: Bytes::from(format!("v2:{i}")),
                    expire: None,
                    condition: SetCondition::Always,
                })
                .await
                .unwrap();
        }
        shard
            .handle
            .send(ShardRequest::Incr {
                key: "counter".into(),
            })
            .await
            .unwrap();

        done_rx.await.unwrap().unwrap();

        // 1. Inspect the snapshot file directly: MUST match exact T_0 state!
        let snap = read_snapshot_map(
            dir.path(),
            #[cfg(feature = "encryption")]
            encryption_key.as_ref(),
        );
        assert!(!snap.contains_key("post_only"));
        for i in 0..INITIAL_STRINGS {
            assert_eq!(
                snap.get(&format!("s:{i}")),
                Some(&SnapValue::String(Bytes::from(format!("v0:{i}")))),
                "snapshot must contain T_0 value for s:{i}"
            );
        }
        assert_eq!(
            snap.get("counter"),
            Some(&SnapValue::String(Bytes::from("10")))
        );
        assert_eq!(
            snap.get("rename_src"),
            Some(&SnapValue::String(Bytes::from("src_val")))
        );
        assert_eq!(
            snap.get("rename_dst"),
            Some(&SnapValue::String(Bytes::from("dst_old")))
        );
        match snap.get("myhash") {
            Some(SnapValue::Hash(map)) => {
                assert_eq!(map.len(), 1);
                assert_eq!(map.get("f1"), Some(&Bytes::from("orig")));
            }
            other => panic!("expected T_0 hash, got {other:?}"),
        }
        match snap.get("mylist") {
            Some(SnapValue::List(list)) => {
                assert_eq!(list.len(), 1);
                assert_eq!(list[0], Bytes::from("init"));
            }
            other => panic!("expected T_0 list, got {other:?}"),
        }
        match snap.get("bpop_list") {
            Some(SnapValue::List(list)) => {
                assert_eq!(list.len(), 2);
            }
            other => panic!("expected T_0 bpop_list with 2 elements, got {other:?}"),
        }

        // 2. Restart and verify recovery state!
        shard.shutdown().await;
        let shard = RunningShard::start(ShardConfig::default(), make_pcfg());

        if append_only {
            // Snapshot + AOF: zero lost post-T_0 writes!
            assert_eq!(
                get(&shard.handle, "post_only").await,
                Some(Bytes::from("after_t0"))
            );
            assert_eq!(get(&shard.handle, "counter").await, Some(Bytes::from("13")));
            assert_eq!(get(&shard.handle, "rename_src").await, None);
            assert_eq!(
                get(&shard.handle, "rename_dst").await,
                Some(Bytes::from("src_val"))
            );
            for i in 0..300 {
                assert_eq!(
                    get(&shard.handle, &format!("s:{i}")).await,
                    Some(Bytes::from(format!("v1:{i}")))
                );
            }
            for i in 300..600 {
                assert_eq!(get(&shard.handle, &format!("s:{i}")).await, None);
            }
            for i in 600..700 {
                assert_eq!(
                    get(&shard.handle, &format!("s:{i}")).await,
                    Some(Bytes::from(format!("v2:{i}")))
                );
            }
            for i in 700..INITIAL_STRINGS {
                assert_eq!(
                    get(&shard.handle, &format!("s:{i}")).await,
                    Some(Bytes::from(format!("v0:{i}")))
                );
            }
            let ShardResponse::HashFields(mut fields) = shard
                .handle
                .send(ShardRequest::HGetAll {
                    key: "myhash".into(),
                })
                .await
                .unwrap()
            else {
                panic!("expected HashFields");
            };
            fields.sort_by(|a, b| a.0.cmp(&b.0));
            assert_eq!(
                fields,
                vec![
                    ("f1".into(), Bytes::from("updated")),
                    ("f2".into(), Bytes::from("added")),
                ]
            );
            let ShardResponse::Array(list) = shard
                .handle
                .send(ShardRequest::LRange {
                    key: "mylist".into(),
                    start: 0,
                    stop: -1,
                })
                .await
                .unwrap()
            else {
                panic!("expected Array");
            };
            assert_eq!(list, vec![Bytes::from("pushed"), Bytes::from("init")]);
            let ShardResponse::Array(bpop) = shard
                .handle
                .send(ShardRequest::LRange {
                    key: "bpop_list".into(),
                    start: 0,
                    stop: -1,
                })
                .await
                .unwrap()
            else {
                panic!("expected Array");
            };
            assert_eq!(bpop, vec![Bytes::from("first")]);
        } else {
            // Snapshot-only: recovered state equals exact T_0 point-in-time state!
            assert_eq!(get(&shard.handle, "post_only").await, None);
            assert_eq!(get(&shard.handle, "counter").await, Some(Bytes::from("10")));
            assert_eq!(
                get(&shard.handle, "rename_src").await,
                Some(Bytes::from("src_val"))
            );
            assert_eq!(
                get(&shard.handle, "rename_dst").await,
                Some(Bytes::from("dst_old"))
            );
            for i in 0..INITIAL_STRINGS {
                assert_eq!(
                    get(&shard.handle, &format!("s:{i}")).await,
                    Some(Bytes::from(format!("v0:{i}")))
                );
            }
        }
        shard.shutdown().await;
    }

    #[tokio::test]
    async fn bg_save_point_in_time_and_post_writes_aof_plaintext() {
        run_bg_save_concurrent_mutations_scenario(
            true,
            #[cfg(feature = "encryption")]
            None,
        )
        .await;
    }

    #[tokio::test]
    async fn bg_save_point_in_time_snapshot_only_plaintext() {
        run_bg_save_concurrent_mutations_scenario(
            false,
            #[cfg(feature = "encryption")]
            None,
        )
        .await;
    }

    #[cfg(feature = "encryption")]
    #[tokio::test]
    async fn bg_save_point_in_time_and_post_writes_encrypted() {
        let key = ember_persistence::encryption::EncryptionKey::from_bytes([0x5A; 32]);
        run_bg_save_concurrent_mutations_scenario(true, Some(key.clone())).await;
        run_bg_save_concurrent_mutations_scenario(false, Some(key)).await;
    }

    #[tokio::test]
    async fn bg_save_concurrent_flushdb_preserves_snapshot_and_aof_recovery() {
        for (append_only, async_flush) in [(true, false), (true, true), (false, true)] {
            let dir = tempfile::tempdir().unwrap();
            let make_pcfg = || ShardPersistenceConfig {
                data_dir: dir.path().to_owned(),
                append_only,
                fsync_policy: FsyncPolicy::Always,
                #[cfg(feature = "encryption")]
                encryption_key: None,
            };

            let shard = RunningShard::start(ShardConfig::default(), make_pcfg());
            const N: usize = 800;
            for i in 0..N {
                shard
                    .handle
                    .send(ShardRequest::Set {
                        key: format!("f:{i}"),
                        value: Bytes::from(format!("val:{i}")),
                        expire: None,
                        condition: SetCondition::Always,
                    })
                    .await
                    .unwrap();
            }

            let (done_tx, done_rx) = oneshot::channel();
            let flush_req = if async_flush {
                ShardRequest::FlushDbAsync
            } else {
                ShardRequest::FlushDb
            };
            let rxs = shard
                .handle
                .dispatch_batch(vec![
                    ShardRequest::StartBackgroundSnapshot {
                        done: Some(done_tx),
                    },
                    flush_req,
                    ShardRequest::Set {
                        key: "after_flush".into(),
                        value: Bytes::from("fresh"),
                        expire: None,
                        condition: SetCondition::Always,
                    },
                ])
                .await
                .unwrap();
            for rx in rxs {
                assert!(matches!(rx.await.unwrap(), ShardResponse::Ok));
            }
            done_rx.await.unwrap().unwrap();

            // Snapshot file must hold all N pre-flush keys and not `after_flush`.
            let snap = read_snapshot_map(
                dir.path(),
                #[cfg(feature = "encryption")]
                None,
            );
            assert_eq!(snap.len(), N);
            assert!(!snap.contains_key("after_flush"));

            shard.shutdown().await;
            let shard = RunningShard::start(ShardConfig::default(), make_pcfg());
            if append_only {
                assert_eq!(
                    get(&shard.handle, "after_flush").await,
                    Some(Bytes::from("fresh"))
                );
                assert!(matches!(
                    shard.handle.send(ShardRequest::DbSize).await.unwrap(),
                    ShardResponse::Len(1)
                ));
            } else {
                assert_eq!(get(&shard.handle, "after_flush").await, None);
                assert!(matches!(
                    shard.handle.send(ShardRequest::DbSize).await.unwrap(),
                    ShardResponse::Len(N)
                ));
            }
            shard.shutdown().await;
        }
    }

    #[tokio::test]
    async fn bg_save_lru_eviction_preserves_t0_snapshot_and_aof_deletes() {
        let dir = tempfile::tempdir().unwrap();
        let config = ShardConfig {
            max_memory: Some(12 * 1024),
            eviction_policy: EvictionPolicy::AllKeysLru,
            ..ShardConfig::default()
        };
        let shard = RunningShard::start_persistent(dir.path(), config.clone());

        for i in 0..8 {
            shard
                .handle
                .send(ShardRequest::Set {
                    key: format!("old:{i}"),
                    value: Bytes::from(vec![b'a'; 1024]),
                    expire: None,
                    condition: SetCondition::Always,
                })
                .await
                .unwrap();
        }
        let ShardResponse::Len(t0_count) = shard.handle.send(ShardRequest::DbSize).await.unwrap()
        else {
            panic!("expected Len");
        };
        assert!(t0_count > 0);

        let (done_tx, done_rx) = oneshot::channel();
        let mut batch = vec![ShardRequest::StartBackgroundSnapshot {
            done: Some(done_tx),
        }];
        for i in 0..15 {
            batch.push(ShardRequest::Set {
                key: format!("new:{i}"),
                value: Bytes::from(vec![b'b'; 1024]),
                expire: None,
                condition: SetCondition::Always,
            });
        }
        let rxs = shard.handle.dispatch_batch(batch).await.unwrap();
        for rx in rxs {
            assert!(matches!(rx.await.unwrap(), ShardResponse::Ok));
        }
        done_rx.await.unwrap().unwrap();

        // Snapshot captured all T_0 keys even though LRU evicted them mid-snapshot.
        let snap = read_snapshot_map(
            dir.path(),
            #[cfg(feature = "encryption")]
            None,
        );
        assert_eq!(snap.len(), t0_count);

        let ShardResponse::Len(live_after) = shard.handle.send(ShardRequest::DbSize).await.unwrap()
        else {
            panic!("expected Len");
        };
        shard.shutdown().await;

        let shard = RunningShard::start_persistent(dir.path(), config);
        let ShardResponse::Len(recovered) = shard.handle.send(ShardRequest::DbSize).await.unwrap()
        else {
            panic!("expected Len");
        };
        assert_eq!(recovered, live_after);
        shard.shutdown().await;
    }

    #[tokio::test]
    async fn bg_save_graceful_shutdown_completes_in_flight_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let shard = RunningShard::start_persistent(dir.path(), ShardConfig::default());
        for i in 0..600 {
            shard
                .handle
                .send(ShardRequest::Set {
                    key: format!("shut:{i}"),
                    value: Bytes::from(format!("v:{i}")),
                    expire: None,
                    condition: SetCondition::Always,
                })
                .await
                .unwrap();
        }

        let (done_tx, done_rx) = oneshot::channel();
        let resp = shard
            .handle
            .send(ShardRequest::StartBackgroundSnapshot {
                done: Some(done_tx),
            })
            .await
            .unwrap();
        assert!(matches!(resp, ShardResponse::Ok));

        // Immediately initiate graceful shutdown while bg_save is still running.
        shard.shutdown().await;
        done_rx.await.unwrap().unwrap();

        let snap = read_snapshot_map(
            dir.path(),
            #[cfg(feature = "encryption")]
            None,
        );
        assert_eq!(snap.len(), 600);
    }

    #[tokio::test]
    async fn bg_save_empty_shard_succeeds() {
        let dir = tempfile::tempdir().unwrap();
        let shard = RunningShard::start_persistent(dir.path(), ShardConfig::default());
        let (done_tx, done_rx) = oneshot::channel();
        let resp = shard
            .handle
            .send(ShardRequest::StartBackgroundSnapshot {
                done: Some(done_tx),
            })
            .await
            .unwrap();
        assert!(matches!(resp, ShardResponse::Ok));
        done_rx.await.unwrap().unwrap();

        let snap = read_snapshot_map(
            dir.path(),
            #[cfg(feature = "encryption")]
            None,
        );
        assert!(snap.is_empty());
        shard.shutdown().await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn bg_save_writer_error_leaves_old_snapshot_and_aof_intact() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let shard = RunningShard::start_persistent(dir.path(), ShardConfig::default());
        shard
            .handle
            .send(ShardRequest::Set {
                key: "k1".into(),
                value: Bytes::from("v1"),
                expire: None,
                condition: SetCondition::Always,
            })
            .await
            .unwrap();
        assert!(matches!(
            shard.handle.send(ShardRequest::Snapshot).await.unwrap(),
            ShardResponse::Ok
        ));
        shard
            .handle
            .send(ShardRequest::Set {
                key: "k2".into(),
                value: Bytes::from("v2"),
                expire: None,
                condition: SetCondition::Always,
            })
            .await
            .unwrap();

        let snap_path = snapshot::snapshot_path(dir.path(), 0);
        let snap_before = std::fs::read(&snap_path).unwrap();

        // Make directory read-only so creating shard-0.snap.tmp fails.
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o500)).unwrap();
        if std::fs::write(dir.path().join("probe"), b"").is_ok() {
            let _ = std::fs::remove_file(dir.path().join("probe"));
            std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
            return; // running as root
        }

        let (done_tx, done_rx) = oneshot::channel();
        let resp = shard
            .handle
            .send(ShardRequest::StartBackgroundSnapshot {
                done: Some(done_tx),
            })
            .await
            .unwrap();
        assert!(matches!(resp, ShardResponse::Ok));
        let err = done_rx.await.unwrap().unwrap_err();
        assert!(err.starts_with("ERR snapshot failed:"), "{err}");

        // Old snapshot must remain untouched; restore permissions and verify full recovery.
        assert_eq!(std::fs::read(&snap_path).unwrap(), snap_before);
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();

        let shard = restart(dir.path(), shard).await;
        assert_eq!(get(&shard.handle, "k1").await, Some(Bytes::from("v1")));
        assert_eq!(get(&shard.handle, "k2").await, Some(Bytes::from("v2")));
        shard.shutdown().await;
    }

    #[tokio::test]
    async fn bg_save_aborted_without_finish_preserves_existing_snapshot_and_cleans_tmp() {
        let dir = tempfile::tempdir().unwrap();
        let path = snapshot::snapshot_path(dir.path(), 0);
        let tmp_path = path.with_extension("snap.tmp");

        // Write a complete, valid initial snapshot with 2 entries.
        let mut ks = Keyspace::new();
        ks.set(
            "keep:1".into(),
            Bytes::from("v1"),
            None,
            SetCondition::Always,
        );
        ks.set(
            "keep:2".into(),
            Bytes::from("v2"),
            None,
            SetCondition::Always,
        );
        write_snapshot(
            &ks,
            &path,
            0,
            #[cfg(feature = "encryption")]
            None,
        )
        .unwrap();
        let snap_before = std::fs::read(&path).unwrap();

        // Start a background snapshot writer directly, send a partial batch,
        // then drop the sender WITHOUT sending SnapshotMsg::Finish (simulating
        // an aborted or panicked shard task mid-save).
        let (tx, mut rx) = mpsc::channel::<SnapshotMsg>(4);
        let writer_path = path.clone();
        let writer_task = tokio::task::spawn_blocking(move || {
            run_snapshot_writer(
                &writer_path,
                0,
                snapshot::generate_snapshot_id(),
                #[cfg(feature = "encryption")]
                None,
                &mut rx,
            )
        });
        tx.send(SnapshotMsg::Batch(vec![SnapEntry {
            key: "partial".into(),
            value: SnapValue::String(Bytes::from("truncated")),
            expires_at_ms: 0,
        }]))
        .await
        .unwrap();
        drop(tx);

        let err = writer_task.await.unwrap().unwrap_err();
        assert!(
            err.to_string().contains("aborted before completion"),
            "unexpected error: {err}"
        );
        assert!(
            !tmp_path.exists(),
            "temp snapshot file should be cleaned up on abort"
        );
        assert_eq!(
            std::fs::read(&path).unwrap(),
            snap_before,
            "aborted background snapshot must NEVER overwrite existing live snapshot"
        );
    }

    #[tokio::test]
    async fn bg_save_cow_captures_renamenx_pushx_and_bzpop() {
        for append_only in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let make_pcfg = || ShardPersistenceConfig {
                data_dir: dir.path().to_owned(),
                append_only,
                fsync_policy: FsyncPolicy::Always,
                #[cfg(feature = "encryption")]
                encryption_key: None,
            };

            let shard = RunningShard::start(ShardConfig::default(), make_pcfg());

            // Seed enough keys to keep the background snapshot active while mutations arrive.
            for i in 0..400 {
                shard
                    .handle
                    .send(ShardRequest::Set {
                        key: format!("pad:{i}"),
                        value: Bytes::from(format!("v:{i}")),
                        expire: None,
                        condition: SetCondition::Always,
                    })
                    .await
                    .unwrap();
            }
            shard
                .handle
                .send(ShardRequest::Set {
                    key: "rn_src".into(),
                    value: Bytes::from("original"),
                    expire: None,
                    condition: SetCondition::Always,
                })
                .await
                .unwrap();
            shard
                .handle
                .send(ShardRequest::LPush {
                    key: "px_list".into(),
                    values: vec![Bytes::from("init")],
                })
                .await
                .unwrap();
            shard
                .handle
                .send(ShardRequest::ZAdd {
                    key: "bz_set".into(),
                    members: vec![(1.0, "a".into()), (2.0, "b".into()), (3.0, "c".into())],
                    flags: crate::types::sorted_set::ZAddFlags::default(),
                })
                .await
                .unwrap();

            let (done_tx, done_rx) = oneshot::channel();
            let (min_waiter, mut min_rx) = crate::shard::ZPopWaiter::new();
            let (max_waiter, mut max_rx) = crate::shard::ZPopWaiter::new();
            let rxs = shard
                .handle
                .dispatch_batch(vec![
                    ShardRequest::StartBackgroundSnapshot {
                        done: Some(done_tx),
                    },
                    ShardRequest::RenameNx {
                        key: "rn_src".into(),
                        newkey: "rn_dst".into(),
                    },
                    ShardRequest::LPushX {
                        key: "px_list".into(),
                        values: vec![Bytes::from("head")],
                    },
                    ShardRequest::RPushX {
                        key: "px_list".into(),
                        values: vec![Bytes::from("tail")],
                    },
                    ShardRequest::BZPopMin {
                        key: "bz_set".into(),
                        waiter: min_waiter,
                    },
                    ShardRequest::BZPopMax {
                        key: "bz_set".into(),
                        waiter: max_waiter,
                    },
                ])
                .await
                .unwrap();

            let mut responses = Vec::with_capacity(rxs.len());
            for rx in rxs {
                responses.push(rx.await.unwrap());
            }
            assert!(matches!(responses[0], ShardResponse::Ok));
            assert!(matches!(responses[1], ShardResponse::Bool(true)));
            assert!(matches!(responses[2], ShardResponse::Len(2)));
            assert!(matches!(responses[3], ShardResponse::Len(3)));
            assert!(matches!(responses[4], ShardResponse::Ok));
            assert!(matches!(responses[5], ShardResponse::Ok));

            let min_popped = min_rx.recv().await.unwrap().unwrap();
            assert_eq!(min_popped, ("bz_set".into(), "a".into(), 1.0));
            let max_popped = max_rx.recv().await.unwrap().unwrap();
            assert_eq!(max_popped, ("bz_set".into(), "c".into(), 3.0));

            done_rx.await.unwrap().unwrap();

            // Snapshot file MUST match exact T_0 state before any of the new mutations.
            let snap = read_snapshot_map(
                dir.path(),
                #[cfg(feature = "encryption")]
                None,
            );
            assert_eq!(
                snap.get("rn_src"),
                Some(&SnapValue::String(Bytes::from("original")))
            );
            assert!(!snap.contains_key("rn_dst"));
            match snap.get("px_list") {
                Some(SnapValue::List(list)) => {
                    assert_eq!(list.len(), 1);
                    assert_eq!(list[0], Bytes::from("init"));
                }
                other => panic!("expected T_0 px_list, got {other:?}"),
            }
            match snap.get("bz_set") {
                Some(SnapValue::SortedSet(members)) => {
                    assert_eq!(members.len(), 3, "T_0 bz_set must retain all 3 members");
                }
                other => panic!("expected T_0 bz_set, got {other:?}"),
            }

            // Restart and verify recovery matches AOF+snapshot (or T_0 snapshot-only).
            shard.shutdown().await;
            let shard = RunningShard::start(ShardConfig::default(), make_pcfg());
            if append_only {
                assert_eq!(get(&shard.handle, "rn_src").await, None);
                assert_eq!(
                    get(&shard.handle, "rn_dst").await,
                    Some(Bytes::from("original"))
                );
                let ShardResponse::Array(list) = shard
                    .handle
                    .send(ShardRequest::LRange {
                        key: "px_list".into(),
                        start: 0,
                        stop: -1,
                    })
                    .await
                    .unwrap()
                else {
                    panic!("expected Array");
                };
                assert_eq!(
                    list,
                    vec![
                        Bytes::from("head"),
                        Bytes::from("init"),
                        Bytes::from("tail")
                    ]
                );
                let ShardResponse::ScoredArray(rem) = shard
                    .handle
                    .send(ShardRequest::ZRange {
                        key: "bz_set".into(),
                        start: 0,
                        stop: -1,
                    })
                    .await
                    .unwrap()
                else {
                    panic!("expected ScoredArray");
                };
                assert_eq!(rem, vec![("b".into(), 2.0)]);
            } else {
                assert_eq!(
                    get(&shard.handle, "rn_src").await,
                    Some(Bytes::from("original"))
                );
                assert_eq!(get(&shard.handle, "rn_dst").await, None);
                let ShardResponse::Len(card) = shard
                    .handle
                    .send(ShardRequest::ZCard {
                        key: "bz_set".into(),
                    })
                    .await
                    .unwrap()
                else {
                    panic!("expected Len");
                };
                assert_eq!(card, 3);
            }
            shard.shutdown().await;
        }
    }

    #[tokio::test]
    async fn bg_save_cow_preserves_hyperloglog_t0_across_concurrent_pfadd_and_pfmerge() {
        for append_only in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let make_pcfg = || ShardPersistenceConfig {
                data_dir: dir.path().to_owned(),
                append_only,
                fsync_policy: FsyncPolicy::Always,
                #[cfg(feature = "encryption")]
                encryption_key: None,
            };

            let shard = RunningShard::start(ShardConfig::default(), make_pcfg());

            // Seed >1,000 filler keys so chunked draining spans multiple chunks,
            // plus two HLL keys ("hll:add" and "hll:merge_dst") and a source ("hll:src").
            for i in 0..1_024 {
                shard
                    .handle
                    .send(ShardRequest::Set {
                        key: format!("pad:{i}"),
                        value: Bytes::from_static(b"x"),
                        expire: None,
                        condition: SetCondition::Always,
                    })
                    .await
                    .unwrap();
            }
            shard
                .handle
                .send(ShardRequest::PfAdd {
                    key: "hll:add".into(),
                    elements: vec![Bytes::from("t0_a"), Bytes::from("t0_b")],
                })
                .await
                .unwrap();
            shard
                .handle
                .send(ShardRequest::PfAdd {
                    key: "hll:merge_dst".into(),
                    elements: vec![Bytes::from("d0")],
                })
                .await
                .unwrap();
            shard
                .handle
                .send(ShardRequest::PfAdd {
                    key: "hll:src".into(),
                    elements: vec![Bytes::from("s1"), Bytes::from("s2"), Bytes::from("s3")],
                })
                .await
                .unwrap();

            let (done_tx, done_rx) = oneshot::channel();
            assert!(matches!(
                shard
                    .handle
                    .send(ShardRequest::StartBackgroundSnapshot {
                        done: Some(done_tx),
                    })
                    .await
                    .unwrap(),
                ShardResponse::Ok
            ));

            // Mutate both HLL keys concurrently while BGSAVE is draining.
            let more: Vec<Bytes> = (0..200).map(|i| Bytes::from(format!("t1:{i}"))).collect();
            shard
                .handle
                .send(ShardRequest::PfAdd {
                    key: "hll:add".into(),
                    elements: more,
                })
                .await
                .unwrap();
            shard
                .handle
                .send(ShardRequest::PfMerge {
                    dest: "hll:merge_dst".into(),
                    sources: vec!["hll:src".into()],
                })
                .await
                .unwrap();

            done_rx.await.unwrap().unwrap();

            // Snapshot must hold exact T_0 HLL registers.
            let snap = read_snapshot_map(
                dir.path(),
                #[cfg(feature = "encryption")]
                None,
            );
            let Some(SnapValue::HyperLogLog(add_snap_bytes)) = snap.get("hll:add") else {
                panic!("expected SnapValue::HyperLogLog for hll:add");
            };
            let add_t0 =
                crate::types::hyperloglog::HyperLogLog::from_dense_bytes(add_snap_bytes).unwrap();
            assert_eq!(
                add_t0.count(),
                2,
                "T_0 snapshot must only contain t0_a/t0_b"
            );

            let Some(SnapValue::HyperLogLog(dst_snap_bytes)) = snap.get("hll:merge_dst") else {
                panic!("expected SnapValue::HyperLogLog for hll:merge_dst");
            };
            let dst_t0 =
                crate::types::hyperloglog::HyperLogLog::from_dense_bytes(dst_snap_bytes).unwrap();
            assert_eq!(dst_t0.count(), 1, "T_0 snapshot must only contain d0");

            // Restart and verify recovery matches AOF+snapshot (or T_0 snapshot-only).
            shard.shutdown().await;
            let shard = RunningShard::start(ShardConfig::default(), make_pcfg());

            let ShardResponse::Integer(add_cnt) = shard
                .handle
                .send(ShardRequest::PfCount {
                    key: "hll:add".into(),
                })
                .await
                .unwrap()
            else {
                panic!("expected Integer");
            };
            let ShardResponse::Integer(dst_cnt) = shard
                .handle
                .send(ShardRequest::PfCount {
                    key: "hll:merge_dst".into(),
                })
                .await
                .unwrap()
            else {
                panic!("expected Integer");
            };

            if append_only {
                assert!(
                    (195..=210).contains(&add_cnt),
                    "expected ~202, got {add_cnt}"
                );
                assert_eq!(dst_cnt, 4, "d0 + s1..s3 should recover via PfSetRegisters");
            } else {
                assert_eq!(add_cnt, 2);
                assert_eq!(dst_cnt, 1);
            }
            shard.shutdown().await;
        }
    }

    /// Reads every record in shard 0's AOF file.
    fn read_aof_records(
        dir: &Path,
        #[cfg(feature = "encryption")] key: Option<&ember_persistence::encryption::EncryptionKey>,
    ) -> Vec<AofRecord> {
        let path = ember_persistence::aof::aof_path(dir, 0);
        #[cfg(feature = "encryption")]
        let mut reader = match key {
            Some(k) => {
                ember_persistence::aof::AofReader::open_encrypted_for_shard(&path, k, 0).unwrap()
            }
            None => ember_persistence::aof::AofReader::open(&path).unwrap(),
        };
        #[cfg(not(feature = "encryption"))]
        let mut reader = ember_persistence::aof::AofReader::open(&path).unwrap();

        let mut records = Vec::new();
        while let Some(rec) = reader.read_record().unwrap() {
            records.push(rec);
        }
        records
    }

    #[cfg(feature = "protobuf")]
    fn make_test_proto_descriptor(package: &str, msg: &str, field: &str) -> Bytes {
        use prost_reflect::prost::Message;
        use prost_reflect::prost_types::{
            DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet,
        };

        let fds = FileDescriptorSet {
            file: vec![FileDescriptorProto {
                name: Some(format!("{package}.proto")),
                package: Some(package.to_owned()),
                message_type: vec![DescriptorProto {
                    name: Some(msg.to_owned()),
                    field: vec![FieldDescriptorProto {
                        name: Some(field.to_owned()),
                        number: Some(1),
                        r#type: Some(9), // TYPE_STRING
                        label: Some(1),  // LABEL_OPTIONAL
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
        let mut buf = Vec::new();
        fds.encode(&mut buf).unwrap();
        Bytes::from(buf)
    }

    async fn run_crash_between_snap_rename_and_aof_compaction(
        #[cfg(feature = "encryption")] key: Option<ember_persistence::encryption::EncryptionKey>,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let pcfg = ShardPersistenceConfig {
            data_dir: dir.path().to_owned(),
            append_only: true,
            fsync_policy: FsyncPolicy::Always,
            #[cfg(feature = "encryption")]
            encryption_key: key.clone(),
        };

        let mut ks = Keyspace::new();
        ks.set(
            "t0_keep".into(),
            Bytes::from("orig"),
            None,
            SetCondition::Always,
        );
        ks.set(
            "counter".into(),
            Bytes::from("10"),
            None,
            SetCondition::Always,
        );

        #[cfg(feature = "protobuf")]
        let schema_registry = crate::schema::SchemaRegistry::shared();
        #[cfg(feature = "protobuf")]
        {
            let desc = make_test_proto_descriptor("crash", "Item", "name");
            schema_registry
                .write()
                .unwrap()
                .register("items/v1".into(), desc)
                .unwrap();
        }

        let aof_path = ember_persistence::aof::aof_path(dir.path(), 0);
        #[cfg(feature = "encryption")]
        let writer = match key {
            Some(ref k) => AofWriter::open_encrypted_for_shard(&aof_path, k.clone(), 0).unwrap(),
            None => AofWriter::open(&aof_path).unwrap(),
        };
        #[cfg(not(feature = "encryption"))]
        let writer = AofWriter::open(&aof_path).unwrap();
        let mut aof_log = aof::AofLog::new(writer, FsyncPolicy::Always, 0);

        // Baseline snapshot + anchored AOF (S_old).
        assert!(matches!(
            handle_snapshot(
                &ks,
                Some(&pcfg),
                Some(&mut aof_log),
                0,
                #[cfg(feature = "protobuf")]
                Some(&schema_registry),
            ),
            ShardResponse::Ok
        ));

        // Start forkless BGSAVE at T0: writes & syncs Checkpoint(S_new) + schemas
        // into the live AOF BEFORE any post-T0 write and BEFORE `.snap` rename.
        let mut bg = start_bg_save(
            &ks,
            Some(&pcfg),
            Some(&mut aof_log),
            0,
            None,
            #[cfg(feature = "protobuf")]
            Some(&schema_registry),
        )
        .unwrap();
        let s_new = bg.snapshot_id;

        // Apply post-T0 writes to live keyspace + live AOF (with FsyncPolicy::Always).
        bg.capture_key("counter", &ks);
        ks.incr("counter").unwrap();
        ks.incr("counter").unwrap();
        ks.set(
            "post_t0".into(),
            Bytes::from("durable_after_crash"),
            None,
            SetCondition::Always,
        );
        let post_records = vec![
            AofRecord::Incr {
                key: "counter".into(),
            },
            AofRecord::Incr {
                key: "counter".into(),
            },
            AofRecord::Set {
                key: "post_t0".into(),
                value: Bytes::from("durable_after_crash"),
                expire_ms: -1,
            },
        ];
        assert!(aof_log.append(&post_records));
        bg.extend_post_aof(post_records);

        // Drive ONLY Phase 1 (snapshot writer) to completion so `.snap.tmp` is
        // atomically renamed to `.snap(S_new)`.
        while let BgSavePhase::Snapshotting(ref s) = bg.phase {
            if s.writer_tx.is_none() {
                break;
            }
            bg.feed_chunk(&ks);
            tokio::task::yield_now().await;
        }
        let BgSavePhase::Snapshotting(ref mut snap_state) = bg.phase else {
            panic!("expected Snapshotting phase");
        };
        let (count, written_id) = (&mut snap_state.writer_done).await.unwrap().unwrap();
        assert_eq!(written_id, s_new);
        assert_eq!(count, 2);

        // SIMULATE CRASH RIGHT HERE: `.snap` is now S_new, while `.aof` was NEVER
        // compacted (still starts at S_old, with Checkpoint(S_new) + schemas +
        // post-T0 writes appended).
        drop(bg);
        drop(aof_log);

        // Recover into a brand-new keyspace and schema registry!
        let mut recovered_ks = Keyspace::new();
        #[cfg(feature = "protobuf")]
        let recovered_registry = crate::schema::SchemaRegistry::shared();
        let res = recover(
            &mut recovered_ks,
            &pcfg,
            0,
            #[cfg(feature = "protobuf")]
            Some(&recovered_registry),
        )
        .unwrap();
        assert!(res.loaded_snapshot);
        assert!(res.replayed_aof);
        assert!(
            !res.stale_aof,
            "live AOF anchored at T0 with Checkpoint(S_new) must NOT be treated as stale"
        );
        assert_eq!(
            get_string(&mut recovered_ks, "t0_keep"),
            Some(Bytes::from("orig"))
        );
        assert_eq!(
            get_string(&mut recovered_ks, "counter"),
            Some(Bytes::from("12"))
        );
        assert_eq!(
            get_string(&mut recovered_ks, "post_t0"),
            Some(Bytes::from("durable_after_crash"))
        );
        #[cfg(feature = "protobuf")]
        assert_eq!(
            recovered_registry.read().unwrap().schema_names(),
            vec!["items/v1"]
        );
    }

    #[tokio::test]
    async fn bg_save_crash_between_snap_rename_and_aof_compaction_preserves_writes_plaintext() {
        run_crash_between_snap_rename_and_aof_compaction(
            #[cfg(feature = "encryption")]
            None,
        )
        .await;
    }

    #[cfg(feature = "encryption")]
    #[tokio::test]
    async fn bg_save_crash_between_snap_rename_and_aof_compaction_preserves_writes_encrypted() {
        let key = ember_persistence::encryption::EncryptionKey::from_bytes([0xA5; 32]);
        run_crash_between_snap_rename_and_aof_compaction(Some(key)).await;
    }

    #[tokio::test]
    async fn bg_save_failed_aof_compaction_preserves_live_aof_without_duplicate_records() {
        let dir = tempfile::tempdir().unwrap();
        let pcfg = ShardPersistenceConfig {
            data_dir: dir.path().to_owned(),
            append_only: true,
            fsync_policy: FsyncPolicy::Always,
            #[cfg(feature = "encryption")]
            encryption_key: None,
        };

        let mut ks = Keyspace::new();
        ks.set(
            "counter".into(),
            Bytes::from("10"),
            None,
            SetCondition::Always,
        );
        let aof_path = ember_persistence::aof::aof_path(dir.path(), 0);
        let mut aof_log =
            aof::AofLog::new(AofWriter::open(&aof_path).unwrap(), FsyncPolicy::Always, 0);
        assert!(matches!(
            handle_snapshot(
                &ks,
                Some(&pcfg),
                Some(&mut aof_log),
                0,
                #[cfg(feature = "protobuf")]
                None,
            ),
            ShardResponse::Ok
        ));

        let (done_tx, done_rx) = oneshot::channel();
        let mut bg = start_bg_save(
            &ks,
            Some(&pcfg),
            Some(&mut aof_log),
            0,
            Some(done_tx),
            #[cfg(feature = "protobuf")]
            None,
        )
        .unwrap();
        let s_new = bg.snapshot_id;

        // Apply post-T0 INCRs (non-idempotent!) so any duplicate record would
        // double-increment on recovery.
        bg.capture_key("counter", &ks);
        ks.incr("counter").unwrap();
        ks.incr("counter").unwrap();
        let post = vec![
            AofRecord::Incr {
                key: "counter".into(),
            },
            AofRecord::Incr {
                key: "counter".into(),
            },
        ];
        assert!(aof_log.append(&post));
        bg.extend_post_aof(post);

        // Complete Phase 1 snapshot writer.
        while let BgSavePhase::Snapshotting(ref s) = bg.phase {
            if s.writer_tx.is_none() {
                break;
            }
            bg.feed_chunk(&ks);
            tokio::task::yield_now().await;
        }
        let snap_res = match bg.phase {
            BgSavePhase::Snapshotting(ref mut s) => (&mut s.writer_done).await,
            _ => unreachable!(),
        };
        let compacting = on_snapshot_completed(bg, snap_res, &ks, Some(&aof_log), 0)
            .into_compacting()
            .expect("should enter CompactingAof phase");

        // Simulate ENOSPC failure during Phase 2 `.aof.tmp` compaction.
        let simulated_enospc = Ok(Err(FormatError::Io(std::io::Error::other(
            "simulated ENOSPC during compaction",
        ))));
        complete_aof_compaction(compacting, simulated_enospc, Some(&mut aof_log), 0);

        let err = done_rx.await.unwrap().unwrap_err();
        assert!(err.starts_with("ERR aof truncate failed:"), "{err}");
        // Live AOF must stay healthy (not poisoned by compaction ENOSPC).
        assert!(!aof_log.failing());
        // Additional post-failure write still lands cleanly in live AOF.
        ks.incr("counter").unwrap();
        assert!(aof_log.append(&[AofRecord::Incr {
            key: "counter".into()
        }]));
        drop(aof_log);

        // Inspect live AOF directly: exactly ONE Checkpoint(s_new) and THREE Incrs.
        let records = read_aof_records(
            dir.path(),
            #[cfg(feature = "encryption")]
            None,
        );
        let cp_count = records
            .iter()
            .filter(|r| matches!(r, AofRecord::Checkpoint { snapshot_id } if *snapshot_id == s_new))
            .count();
        let incr_count = records
            .iter()
            .filter(|r| matches!(r, AofRecord::Incr { key } if key == "counter"))
            .count();
        assert_eq!(cp_count, 1, "must not append duplicate Checkpoint(S_new)");
        assert_eq!(
            incr_count, 3,
            "must not duplicate post_snapshot_aof records"
        );

        // Full recovery restores exact counter = 13 (10 + 3).
        let mut recovered = Keyspace::new();
        let res = recover(
            &mut recovered,
            &pcfg,
            0,
            #[cfg(feature = "protobuf")]
            None,
        )
        .unwrap();
        assert!(res.loaded_snapshot && res.replayed_aof && !res.stale_aof);
        assert_eq!(
            get_string(&mut recovered, "counter"),
            Some(Bytes::from("13"))
        );
    }

    #[tokio::test]
    async fn bg_save_aborted_after_t0_checkpoint_recovers_all_pre_and_post_writes() {
        let dir = tempfile::tempdir().unwrap();
        let pcfg = ShardPersistenceConfig {
            data_dir: dir.path().to_owned(),
            append_only: true,
            fsync_policy: FsyncPolicy::Always,
            #[cfg(feature = "encryption")]
            encryption_key: None,
        };

        let mut ks = Keyspace::new();
        ks.set("k1".into(), Bytes::from("v1"), None, SetCondition::Always);
        let aof_path = ember_persistence::aof::aof_path(dir.path(), 0);
        let mut aof_log =
            aof::AofLog::new(AofWriter::open(&aof_path).unwrap(), FsyncPolicy::Always, 0);
        assert!(matches!(
            handle_snapshot(
                &ks,
                Some(&pcfg),
                Some(&mut aof_log),
                0,
                #[cfg(feature = "protobuf")]
                None,
            ),
            ShardResponse::Ok
        ));
        let snap_before = std::fs::read(snapshot::snapshot_path(dir.path(), 0)).unwrap();

        // Pre-T0 write after S_old.
        ks.set("k2".into(), Bytes::from("v2"), None, SetCondition::Always);
        assert!(aof_log.append(&[set("k2", "v2")]));

        // Start BGSAVE (appends Checkpoint(S_new) to live AOF) then immediately
        // abort before Finish so `.snap` remains S_old!
        let bg = start_bg_save(
            &ks,
            Some(&pcfg),
            Some(&mut aof_log),
            0,
            None,
            #[cfg(feature = "protobuf")]
            None,
        )
        .unwrap();
        drop(bg);

        // Post-T0 write after unused Checkpoint(S_new).
        ks.set("k3".into(), Bytes::from("v3"), None, SetCondition::Always);
        assert!(aof_log.append(&[set("k3", "v3")]));
        drop(aof_log);

        assert_eq!(
            std::fs::read(snapshot::snapshot_path(dir.path(), 0)).unwrap(),
            snap_before
        );

        let mut recovered = Keyspace::new();
        let res = recover(
            &mut recovered,
            &pcfg,
            0,
            #[cfg(feature = "protobuf")]
            None,
        )
        .unwrap();
        assert!(res.loaded_snapshot && res.replayed_aof && !res.stale_aof);
        assert_eq!(get_string(&mut recovered, "k1"), Some(Bytes::from("v1")));
        assert_eq!(get_string(&mut recovered, "k2"), Some(Bytes::from("v2")));
        assert_eq!(get_string(&mut recovered, "k3"), Some(Bytes::from("v3")));
    }

    #[tokio::test]
    async fn bg_save_post_snapshot_aof_cap_skips_compaction_and_recovers_all_writes() {
        let dir = tempfile::tempdir().unwrap();
        let pcfg = ShardPersistenceConfig {
            data_dir: dir.path().to_owned(),
            append_only: true,
            fsync_policy: FsyncPolicy::Always,
            #[cfg(feature = "encryption")]
            encryption_key: None,
        };

        let mut ks = Keyspace::new();
        ks.set("base".into(), Bytes::from("t0"), None, SetCondition::Always);
        let aof_path = ember_persistence::aof::aof_path(dir.path(), 0);
        let mut aof_log =
            aof::AofLog::new(AofWriter::open(&aof_path).unwrap(), FsyncPolicy::Always, 0);
        assert!(matches!(
            handle_snapshot(
                &ks,
                Some(&pcfg),
                Some(&mut aof_log),
                0,
                #[cfg(feature = "protobuf")]
                None,
            ),
            ShardResponse::Ok
        ));

        let (done_tx, done_rx) = oneshot::channel();
        let limits = BgSaveLimits {
            max_post_aof_bytes: 1024,
            max_ready_batch_bytes: 1024 * 1024,
            max_tail_aof_bytes: 512,
        };
        let mut bg = start_bg_save_with_limits(
            &ks,
            Some(&pcfg),
            Some(&mut aof_log),
            0,
            Some(done_tx),
            limits,
            #[cfg(feature = "protobuf")]
            None,
        )
        .unwrap();

        // Push >2 KiB of post-T0 writes (exceeding the 1024-byte cap).
        for i in 0..8 {
            let key = format!("post:{i}");
            let val = Bytes::from(vec![b'p'; 256]);
            ks.set(key.clone(), val.clone(), None, SetCondition::Always);
            let rec = AofRecord::Set {
                key,
                value: val,
                expire_ms: -1,
            };
            assert!(aof_log.append(std::slice::from_ref(&rec)));
            bg.extend_post_aof([rec]);
        }

        assert!(
            bg.compaction_skipped,
            "exceeding max_post_aof_bytes must mark compaction skipped"
        );
        if let BgSavePhase::Snapshotting(ref s) = bg.phase {
            assert!(s.post_snapshot_aof.is_empty());
            assert_eq!(s.post_snapshot_aof.capacity(), 0);
            assert_eq!(s.post_snapshot_aof_bytes, 0);
        } else {
            panic!("expected Snapshotting phase");
        }

        while let BgSavePhase::Snapshotting(ref s) = bg.phase {
            if s.writer_tx.is_none() {
                break;
            }
            bg.feed_chunk(&ks);
            tokio::task::yield_now().await;
        }
        let snap_res = match bg.phase {
            BgSavePhase::Snapshotting(ref mut s) => (&mut s.writer_done).await,
            _ => unreachable!(),
        };
        // Skipped compaction finishes immediately without spawning Phase 2.
        let next = on_snapshot_completed(bg, snap_res, &ks, Some(&aof_log), 0).into_compacting();
        assert!(next.is_none());
        done_rx.await.unwrap().unwrap();
        drop(aof_log);

        // Full recovery from `.snap(S_new)` + live AOF loses zero writes.
        let mut recovered = Keyspace::new();
        let res = recover(
            &mut recovered,
            &pcfg,
            0,
            #[cfg(feature = "protobuf")]
            None,
        )
        .unwrap();
        assert!(res.loaded_snapshot && res.replayed_aof && !res.stale_aof);
        assert_eq!(get_string(&mut recovered, "base"), Some(Bytes::from("t0")));
        for i in 0..8 {
            assert_eq!(
                get_string(&mut recovered, &format!("post:{i}")),
                Some(Bytes::from(vec![b'p'; 256]))
            );
        }
    }

    #[tokio::test]
    async fn bg_save_tail_aof_cap_during_compaction_cleans_tmp_and_recovers() {
        let dir = tempfile::tempdir().unwrap();
        let pcfg = ShardPersistenceConfig {
            data_dir: dir.path().to_owned(),
            append_only: true,
            fsync_policy: FsyncPolicy::Always,
            #[cfg(feature = "encryption")]
            encryption_key: None,
        };

        let mut ks = Keyspace::new();
        ks.set("base".into(), Bytes::from("t0"), None, SetCondition::Always);
        let aof_path = ember_persistence::aof::aof_path(dir.path(), 0);
        let mut aof_log =
            aof::AofLog::new(AofWriter::open(&aof_path).unwrap(), FsyncPolicy::Always, 0);
        assert!(matches!(
            handle_snapshot(
                &ks,
                Some(&pcfg),
                Some(&mut aof_log),
                0,
                #[cfg(feature = "protobuf")]
                None,
            ),
            ShardResponse::Ok
        ));

        let (done_tx, done_rx) = oneshot::channel();
        let limits = BgSaveLimits {
            max_post_aof_bytes: 64 * 1024,
            max_ready_batch_bytes: 64 * 1024,
            max_tail_aof_bytes: 256,
        };
        let mut bg = start_bg_save_with_limits(
            &ks,
            Some(&pcfg),
            Some(&mut aof_log),
            0,
            Some(done_tx),
            limits,
            #[cfg(feature = "protobuf")]
            None,
        )
        .unwrap();

        while let BgSavePhase::Snapshotting(ref s) = bg.phase {
            if s.writer_tx.is_none() {
                break;
            }
            bg.feed_chunk(&ks);
            tokio::task::yield_now().await;
        }
        let snap_res = match bg.phase {
            BgSavePhase::Snapshotting(ref mut s) => (&mut s.writer_done).await,
            _ => unreachable!(),
        };
        let mut compacting = on_snapshot_completed(bg, snap_res, &ks, Some(&aof_log), 0)
            .into_compacting()
            .expect("should enter CompactingAof");

        // Push >256 B of T1->T2 tail writes into live AOF + tail buffer.
        for i in 0..4 {
            let key = format!("tail:{i}");
            let val = Bytes::from(vec![b't'; 128]);
            let rec = AofRecord::Set {
                key,
                value: val,
                expire_ms: -1,
            };
            assert!(aof_log.append(std::slice::from_ref(&rec)));
            compacting.extend_post_aof([rec]);
        }
        assert!(compacting.compaction_skipped);

        let comp_res = match compacting.phase {
            BgSavePhase::CompactingAof(ref mut c) => (&mut c.compactor_done).await,
            _ => unreachable!(),
        };
        complete_aof_compaction(compacting, comp_res, Some(&mut aof_log), 0);
        done_rx.await.unwrap().unwrap();
        assert!(!aof_path.with_extension("aof.tmp").exists());
        drop(aof_log);

        let mut recovered = Keyspace::new();
        let res = recover(
            &mut recovered,
            &pcfg,
            0,
            #[cfg(feature = "protobuf")]
            None,
        )
        .unwrap();
        assert!(res.loaded_snapshot && res.replayed_aof && !res.stale_aof);
        for i in 0..4 {
            assert_eq!(
                get_string(&mut recovered, &format!("tail:{i}")),
                Some(Bytes::from(vec![b't'; 128]))
            );
        }
    }

    #[tokio::test]
    async fn bg_save_ready_batches_cap_aborts_cleanly_preserving_live_snapshot_and_aof() {
        let dir = tempfile::tempdir().unwrap();
        let pcfg = ShardPersistenceConfig {
            data_dir: dir.path().to_owned(),
            append_only: true,
            fsync_policy: FsyncPolicy::Always,
            #[cfg(feature = "encryption")]
            encryption_key: None,
        };

        let mut ks = Keyspace::new();
        for i in 0..64 {
            ks.set(
                format!("k:{i}"),
                Bytes::from(vec![b'v'; 512]),
                None,
                SetCondition::Always,
            );
        }
        let aof_path = ember_persistence::aof::aof_path(dir.path(), 0);
        let mut aof_log =
            aof::AofLog::new(AofWriter::open(&aof_path).unwrap(), FsyncPolicy::Always, 0);
        assert!(matches!(
            handle_snapshot(
                &ks,
                Some(&pcfg),
                Some(&mut aof_log),
                0,
                #[cfg(feature = "protobuf")]
                None,
            ),
            ShardResponse::Ok
        ));
        let snap_path = snapshot::snapshot_path(dir.path(), 0);
        let snap_before = std::fs::read(&snap_path).unwrap();

        // Construct a BgSaveState backed by a small unconsumed channel (simulating
        // a stalled disk writer) so CoW captures spill into `ready_batches`.
        let s_new = snapshot::generate_snapshot_id();
        aof_log.anchor_bg_save(s_new, &[]).unwrap();
        let (writer_tx, _stalled_rx) = mpsc::channel::<SnapshotMsg>(1);
        let (done_tx, done_rx) = oneshot::channel();
        let (writer_done_tx, writer_done_rx) = oneshot::channel();

        let mut unemitted = IndexSet::with_hasher(ahash::RandomState::default());
        for key in ks.iter_live_keys() {
            unemitted.insert(key.clone());
        }
        let mut bg = BgSaveState {
            phase: BgSavePhase::Snapshotting(Box::new(SnapshottingState {
                unemitted,
                flushed_entries: None,
                batch: Vec::new(),
                batch_bytes: 0,
                ready_batches: VecDeque::new(),
                ready_batch_bytes: 0,
                writer_tx: Some(writer_tx),
                finish_pending: false,
                writer_done: writer_done_rx,
                schema_records: Vec::new(),
                post_snapshot_aof: Vec::new(),
                post_snapshot_aof_bytes: 0,
                writer_failed: false,
                aborted_reason: None,
            })),
            snapshot_id: s_new,
            aof_pre_anchored: true,
            compaction_skipped: false,
            require_aof_compaction: false,
            limits: BgSaveLimits {
                max_post_aof_bytes: 64 * 1024,
                max_ready_batch_bytes: 1024,
                max_tail_aof_bytes: 64 * 1024,
            },
            shard_id: 0,
            origin: BgSaveOrigin::Client,
            done: Some(done_tx),
        };

        // Trigger CoW captures until `ready_batches` exceeds 1024 bytes.
        for i in 0..20 {
            let key = format!("k:{i}");
            bg.capture_key(&key, &ks);
            ks.set(
                key.clone(),
                Bytes::from("mutated"),
                None,
                SetCondition::Always,
            );
            assert!(aof_log.append(&[set(&key, "mutated")]));
        }

        match &bg.phase {
            BgSavePhase::Snapshotting(s) => {
                assert!(
                    s.writer_failed,
                    "snapshot must abort on CoW buffer overflow"
                );
                assert!(s.aborted_reason.is_some());
                assert!(s.writer_tx.is_none());
                assert_eq!(s.ready_batch_bytes, 0);
                assert!(s.ready_batches.is_empty());
                assert!(s.unemitted.is_empty());
            }
            _ => panic!("expected Snapshotting"),
        }

        // Simulate writer task observing closed channel and exiting with BrokenPipe.
        let _ = writer_done_tx.send(Err(FormatError::Io(std::io::Error::new(
            std::io::ErrorKind::BrokenPipe,
            "background snapshot aborted before completion",
        ))));
        let res = match bg.phase {
            BgSavePhase::Snapshotting(ref mut s) => (&mut s.writer_done).await,
            _ => unreachable!(),
        };
        assert!(on_snapshot_completed(bg, res, &ks, Some(&aof_log), 0)
            .into_compacting()
            .is_none());
        let err = done_rx.await.unwrap().unwrap_err();
        assert!(err.contains("CoW buffer exceeded memory limit"), "{err}");
        assert_eq!(std::fs::read(&snap_path).unwrap(), snap_before);
        drop(aof_log);

        // Existing snapshot + live AOF still recover every mutated and untouched key.
        let mut recovered = Keyspace::new();
        let rec = recover(
            &mut recovered,
            &pcfg,
            0,
            #[cfg(feature = "protobuf")]
            None,
        )
        .unwrap();
        assert!(rec.loaded_snapshot && rec.replayed_aof && !rec.stale_aof);
        assert_eq!(
            get_string(&mut recovered, "k:0"),
            Some(Bytes::from("mutated"))
        );
        assert_eq!(
            get_string(&mut recovered, "k:63"),
            Some(Bytes::from(vec![b'v'; 512]))
        );
    }

    #[tokio::test]
    async fn bg_save_flushdb_moves_owned_entries_without_cloning_into_ready_batches() {
        let dir = tempfile::tempdir().unwrap();
        let pcfg = ShardPersistenceConfig {
            data_dir: dir.path().to_owned(),
            append_only: true,
            fsync_policy: FsyncPolicy::Always,
            #[cfg(feature = "encryption")]
            encryption_key: None,
        };

        let mut ks = Keyspace::new();
        const N: usize = 600;
        for i in 0..N {
            ks.set(
                format!("f:{i}"),
                Bytes::from(vec![b'a'; 1024]),
                None,
                SetCondition::Always,
            );
        }
        ks.rpush("l:0", &[Bytes::from("x"), Bytes::from("y")])
            .unwrap();
        ks.hset("h:0", &[("field".into(), Bytes::from("val"))])
            .unwrap();

        let aof_path = ember_persistence::aof::aof_path(dir.path(), 0);
        let mut aof_log =
            aof::AofLog::new(AofWriter::open(&aof_path).unwrap(), FsyncPolicy::Always, 0);
        assert!(matches!(
            handle_snapshot(
                &ks,
                Some(&pcfg),
                Some(&mut aof_log),
                0,
                #[cfg(feature = "protobuf")]
                None,
            ),
            ShardResponse::Ok
        ));

        // Tiny ready_batch cap (4 KiB vs >600 KiB keyspace): synchronous cloning
        // into ready_batches on FLUSHDB would blow past this cap by >150x!
        let (done_tx, done_rx) = oneshot::channel();
        let limits = BgSaveLimits {
            max_post_aof_bytes: 1024 * 1024,
            max_ready_batch_bytes: 4096,
            max_tail_aof_bytes: 1024 * 1024,
        };
        let mut bg = start_bg_save_with_limits(
            &ks,
            Some(&pcfg),
            Some(&mut aof_log),
            0,
            Some(done_tx),
            limits,
            #[cfg(feature = "protobuf")]
            None,
        )
        .unwrap();

        // Execute FLUSHDB path: move EntryMap in O(1) into `bg.flushed_entries`.
        assert!(bg.needs_flush_take());
        let old = ks.take_entries_for_flush();
        bg.install_flushed_entries(old);
        assert!(ks.is_empty());
        assert!(!bg.needs_cow());
        assert!(aof_log.append(&[AofRecord::FlushAll]));
        bg.extend_post_aof([AofRecord::FlushAll]);

        // Zero bytes queued in ready_batches!
        if let BgSavePhase::Snapshotting(ref s) = bg.phase {
            assert!(s.ready_batches.is_empty());
            assert_eq!(s.ready_batch_bytes, 0);
            assert!(s.flushed_entries.is_some());
        } else {
            panic!("expected Snapshotting");
        }

        // Recreate a key that existed at T0 BEFORE draining `flushed_entries`:
        // capture_key must be a no-op so T0 value in `flushed_entries` stays intact!
        bg.capture_key("f:0", &ks);
        ks.set(
            "f:0".into(),
            Bytes::from("post_flush"),
            None,
            SetCondition::Always,
        );
        let post_set = set("f:0", "post_flush");
        assert!(aof_log.append(std::slice::from_ref(&post_set)));
        bg.extend_post_aof([post_set]);

        // Drain cooperatively and complete both phases cleanly.
        bg.finish_on_shutdown(&ks, Some(&mut aof_log), 0).await;
        done_rx.await.unwrap().unwrap();
        drop(aof_log);

        // Snapshot MUST contain all N + 2 original T0 entries (with original f:0).
        let snap = read_snapshot_map(
            dir.path(),
            #[cfg(feature = "encryption")]
            None,
        );
        assert_eq!(snap.len(), N + 2);
        assert_eq!(
            snap.get("f:0"),
            Some(&SnapValue::String(Bytes::from(vec![b'a'; 1024])))
        );

        // Recovery replays FlushAll + SET f:0 post_flush -> exact live state!
        let mut recovered = Keyspace::new();
        let res = recover(
            &mut recovered,
            &pcfg,
            0,
            #[cfg(feature = "protobuf")]
            None,
        )
        .unwrap();
        assert!(res.loaded_snapshot && res.replayed_aof && !res.stale_aof);
        assert_eq!(recovered.len(), 1);
        assert_eq!(
            get_string(&mut recovered, "f:0"),
            Some(Bytes::from("post_flush"))
        );
    }

    #[tokio::test]
    async fn bg_save_concurrent_tail_writes_during_offthread_aof_compaction_survive() {
        let dir = tempfile::tempdir().unwrap();
        let pcfg = ShardPersistenceConfig {
            data_dir: dir.path().to_owned(),
            append_only: true,
            fsync_policy: FsyncPolicy::Always,
            #[cfg(feature = "encryption")]
            encryption_key: Some(ember_persistence::encryption::EncryptionKey::from_bytes(
                [0x4E; 32],
            )),
        };

        let mut ks = Keyspace::new();
        ks.set("t0".into(), Bytes::from("v0"), None, SetCondition::Always);
        let aof_path = ember_persistence::aof::aof_path(dir.path(), 0);
        #[cfg(feature = "encryption")]
        let writer =
            AofWriter::open_encrypted_for_shard(&aof_path, pcfg.encryption_key.clone().unwrap(), 0)
                .unwrap();
        #[cfg(not(feature = "encryption"))]
        let writer = AofWriter::open(&aof_path).unwrap();
        let mut aof_log = aof::AofLog::new(writer, FsyncPolicy::Always, 0);
        assert!(matches!(
            handle_snapshot(
                &ks,
                Some(&pcfg),
                Some(&mut aof_log),
                0,
                #[cfg(feature = "protobuf")]
                None,
            ),
            ShardResponse::Ok
        ));

        let (done_tx, done_rx) = oneshot::channel();
        let mut bg = start_bg_save(
            &ks,
            Some(&pcfg),
            Some(&mut aof_log),
            0,
            Some(done_tx),
            #[cfg(feature = "protobuf")]
            None,
        )
        .unwrap();

        // T0..T1 write
        let w1 = set("t0_t1", "v1");
        assert!(aof_log.append(std::slice::from_ref(&w1)));
        bg.extend_post_aof([w1]);

        while let BgSavePhase::Snapshotting(ref s) = bg.phase {
            if s.writer_tx.is_none() {
                break;
            }
            bg.feed_chunk(&ks);
            tokio::task::yield_now().await;
        }
        let snap_res = match bg.phase {
            BgSavePhase::Snapshotting(ref mut s) => (&mut s.writer_done).await,
            _ => unreachable!(),
        };
        let mut compacting = on_snapshot_completed(bg, snap_res, &ks, Some(&aof_log), 0)
            .into_compacting()
            .expect("should enter CompactingAof");

        // T1..T2 tail writes arriving while `.aof.tmp` stages off-thread!
        let w2 = set("t1_t2", "v2");
        assert!(aof_log.append(std::slice::from_ref(&w2)));
        compacting.extend_post_aof([w2]);

        let comp_res = match compacting.phase {
            BgSavePhase::CompactingAof(ref mut c) => (&mut c.compactor_done).await,
            _ => unreachable!(),
        };
        complete_aof_compaction(compacting, comp_res, Some(&mut aof_log), 0);
        done_rx.await.unwrap().unwrap();

        // Post-T2 write into newly installed encrypted/plaintext AOF.
        let w3 = set("post_t2", "v3");
        assert!(aof_log.append(&[w3]));
        drop(aof_log);

        let mut recovered = Keyspace::new();
        let res = recover(
            &mut recovered,
            &pcfg,
            0,
            #[cfg(feature = "protobuf")]
            None,
        )
        .unwrap();
        assert!(res.loaded_snapshot && res.replayed_aof && !res.stale_aof);
        assert_eq!(get_string(&mut recovered, "t0"), Some(Bytes::from("v0")));
        assert_eq!(get_string(&mut recovered, "t0_t1"), Some(Bytes::from("v1")));
        assert_eq!(get_string(&mut recovered, "t1_t2"), Some(Bytes::from("v2")));
        assert_eq!(
            get_string(&mut recovered, "post_t2"),
            Some(Bytes::from("v3"))
        );
    }

    #[tokio::test]
    async fn post_snapshot_persist_and_expire_survive_recovery_when_snapshot_ttl_elapsed() {
        let dir = tempfile::tempdir().unwrap();
        let pcfg = ShardPersistenceConfig {
            data_dir: dir.path().to_owned(),
            append_only: true,
            fsync_policy: FsyncPolicy::Always,
            #[cfg(feature = "encryption")]
            encryption_key: None,
        };

        let shard = RunningShard::start_persistent(dir.path(), ShardConfig::default());
        for (k, v) in [
            ("persisted", "keep_forever"),
            ("extended", "keep_longer"),
            ("renamed", "keep_renamed"),
            ("ephemeral", "must_die"),
        ] {
            assert!(matches!(
                shard
                    .handle
                    .send(ShardRequest::Set {
                        key: k.into(),
                        value: Bytes::from(v),
                        expire: Some(Duration::from_millis(80)),
                        condition: SetCondition::Always,
                    })
                    .await
                    .unwrap(),
                ShardResponse::Ok
            ));
        }

        // Write snapshot while all 4 keys have short TTLs.
        assert!(matches!(
            shard.handle.send(ShardRequest::Snapshot).await.unwrap(),
            ShardResponse::Ok
        ));

        // Immediately after snapshot (before TTL elapses), PERSIST, EXPIRE, and RENAME + PERSIST.
        assert!(matches!(
            shard
                .handle
                .send(ShardRequest::Persist {
                    key: "persisted".into(),
                })
                .await
                .unwrap(),
            ShardResponse::Bool(true)
        ));
        assert!(matches!(
            shard
                .handle
                .send(ShardRequest::Expire {
                    key: "extended".into(),
                    seconds: 3600,
                })
                .await
                .unwrap(),
            ShardResponse::Bool(true)
        ));
        assert!(matches!(
            shard
                .handle
                .send(ShardRequest::Rename {
                    key: "renamed".into(),
                    newkey: "renamed_dst".into(),
                })
                .await
                .unwrap(),
            ShardResponse::Ok
        ));
        assert!(matches!(
            shard
                .handle
                .send(ShardRequest::Persist {
                    key: "renamed_dst".into(),
                })
                .await
                .unwrap(),
            ShardResponse::Bool(true)
        ));

        // Shut down, wait until the original 80ms snapshot TTL has definitely elapsed, then recover.
        shard.shutdown().await;
        tokio::time::sleep(Duration::from_millis(140)).await;

        let mut recovered = Keyspace::new();
        let res = recover(
            &mut recovered,
            &pcfg,
            0,
            #[cfg(feature = "protobuf")]
            None,
        )
        .unwrap();
        assert!(res.loaded_snapshot && res.replayed_aof && !res.stale_aof);
        assert_eq!(
            get_string(&mut recovered, "persisted"),
            Some(Bytes::from("keep_forever"))
        );
        assert_eq!(
            get_string(&mut recovered, "extended"),
            Some(Bytes::from("keep_longer"))
        );
        assert_eq!(
            get_string(&mut recovered, "renamed_dst"),
            Some(Bytes::from("keep_renamed"))
        );
        assert_eq!(get_string(&mut recovered, "ephemeral"), None);
    }

    #[tokio::test]
    async fn expired_key_reuse_with_incr_and_lpush_replays_cleanly_after_restart() {
        let dir = tempfile::tempdir().unwrap();
        // Use a long expiry_interval so keys expire lazily right on the mutating commands
        // (INCR / LPUSH), exercising synthetic DEL emission in `dispatch_logged`.
        let cfg = ShardConfig {
            expiry_interval: Duration::from_secs(60),
            ..ShardConfig::default()
        };
        let shard = RunningShard::start_persistent(dir.path(), cfg.clone());

        assert!(matches!(
            shard
                .handle
                .send(ShardRequest::Set {
                    key: "ctr".into(),
                    value: Bytes::from("41"),
                    expire: Some(Duration::from_millis(40)),
                    condition: SetCondition::Always,
                })
                .await
                .unwrap(),
            ShardResponse::Ok
        ));
        assert!(matches!(
            shard
                .handle
                .send(ShardRequest::Set {
                    key: "list_key".into(),
                    value: Bytes::from("old_string"),
                    expire: Some(Duration::from_millis(40)),
                    condition: SetCondition::Always,
                })
                .await
                .unwrap(),
            ShardResponse::Ok
        ));

        tokio::time::sleep(Duration::from_millis(80)).await;

        // Reuse expired string key with INCR -> must start fresh at 1 (not 42).
        assert!(matches!(
            shard
                .handle
                .send(ShardRequest::Incr { key: "ctr".into() })
                .await
                .unwrap(),
            ShardResponse::Integer(1)
        ));
        // Reuse expired string key with LPUSH -> must create a new list (not WRONGTYPE).
        assert!(matches!(
            shard
                .handle
                .send(ShardRequest::LPush {
                    key: "list_key".into(),
                    values: vec![Bytes::from("item1")],
                })
                .await
                .unwrap(),
            ShardResponse::Len(1)
        ));

        let shard = restart(dir.path(), shard).await;
        assert_eq!(get(&shard.handle, "ctr").await, Some(Bytes::from("1")));
        assert!(matches!(
            shard
                .handle
                .send(ShardRequest::LRange {
                    key: "list_key".into(),
                    start: 0,
                    stop: -1,
                })
                .await
                .unwrap(),
            ShardResponse::Array(items) if items == vec![Bytes::from("item1")]
        ));
        shard.shutdown().await;
    }

    #[tokio::test]
    async fn bg_save_recovers_encrypted_aof_when_frame_limit_reached() {
        let dir = tempfile::tempdir().unwrap();
        let pcfg = ShardPersistenceConfig {
            data_dir: dir.path().to_owned(),
            append_only: true,
            fsync_policy: FsyncPolicy::Always,
            #[cfg(feature = "encryption")]
            encryption_key: Some(ember_persistence::encryption::EncryptionKey::from_bytes(
                [0x5B; 32],
            )),
        };

        let mut ks = Keyspace::new();
        ks.set("k".into(), Bytes::from("v"), None, SetCondition::Always);
        let aof_path = ember_persistence::aof::aof_path(dir.path(), 0);
        #[cfg(feature = "encryption")]
        let writer =
            AofWriter::open_encrypted_for_shard(&aof_path, pcfg.encryption_key.clone().unwrap(), 0)
                .unwrap();
        #[cfg(not(feature = "encryption"))]
        let writer = AofWriter::open(&aof_path).unwrap();
        let mut aof_log = aof::AofLog::new(writer, FsyncPolicy::Always, 0);
        assert!(aof_log.append(&[set("k", "v")]));

        // Simulate reaching MAX_ENCRYPTED_FRAMES: live appends and T0 anchor
        // are blocked, so BGSAVE must skip T0 anchor and install a fresh AOF.
        aof_log.force_frame_limit_reached = true;
        assert!(aof_log.cannot_append());
        assert!(aof_log.failing());
        assert!(!aof_log.append(&[set("blocked", "nope")]));

        let (done_tx, done_rx) = oneshot::channel();
        let bg = start_bg_save(
            &ks,
            Some(&pcfg),
            Some(&mut aof_log),
            0,
            Some(done_tx),
            #[cfg(feature = "protobuf")]
            None,
        )
        .expect("BGSAVE must start even when encrypted AOF hit frame limit");
        assert!(!bg.aof_pre_anchored);

        bg.finish_on_shutdown(&ks, Some(&mut aof_log), 0).await;
        done_rx
            .await
            .unwrap()
            .expect("BGSAVE compaction must succeed and install fresh AOF");
        assert!(!aof_log.cannot_append());
        assert!(!aof_log.failing());
        assert!(aof_log.append(&[set("after", "recovered")]));
        drop(aof_log);

        let mut recovered = Keyspace::new();
        recover(
            &mut recovered,
            &pcfg,
            0,
            #[cfg(feature = "protobuf")]
            None,
        )
        .unwrap();
        assert_eq!(get_string(&mut recovered, "k"), Some(Bytes::from("v")));
        assert_eq!(
            get_string(&mut recovered, "after"),
            Some(Bytes::from("recovered"))
        );
    }

    #[tokio::test]
    async fn bgrewriteaof_fails_when_compaction_skipped_by_delta_cap_while_bgsave_succeeds() {
        let dir = tempfile::tempdir().unwrap();
        let pcfg = ShardPersistenceConfig {
            data_dir: dir.path().to_owned(),
            append_only: true,
            fsync_policy: FsyncPolicy::Always,
            #[cfg(feature = "encryption")]
            encryption_key: None,
        };
        let mut ks = Keyspace::new();
        ks.set("k".into(), Bytes::from("v"), None, SetCondition::Always);
        let aof_path = ember_persistence::aof::aof_path(dir.path(), 0);
        let mut aof_log =
            aof::AofLog::new(AofWriter::open(&aof_path).unwrap(), FsyncPolicy::Always, 0);

        let tiny_limits = BgSaveLimits {
            max_post_aof_bytes: 16,
            max_ready_batch_bytes: 1024 * 1024,
            max_tail_aof_bytes: 16,
        };

        // 1. BGREWRITEAOF (`require_aof_compaction = true`) returns Err when post-AOF cap skips compaction.
        let (done_tx, done_rx) = oneshot::channel();
        let mut bg = start_bg_save_with_limits(
            &ks,
            Some(&pcfg),
            Some(&mut aof_log),
            0,
            Some(done_tx),
            tiny_limits,
            #[cfg(feature = "protobuf")]
            None,
        )
        .unwrap();
        bg.set_require_aof_compaction(true);
        let big_write = set("big", &"x".repeat(64));
        assert!(aof_log.append(std::slice::from_ref(&big_write)));
        bg.extend_post_aof([big_write]);
        assert!(bg.compaction_skipped);
        bg.finish_on_shutdown(&ks, Some(&mut aof_log), 0).await;
        let err = done_rx.await.unwrap().unwrap_err();
        assert!(err.contains("aof rewrite skipped"), "unexpected err: {err}");

        // 2. BGSAVE (`require_aof_compaction = false`) still succeeds when compaction is skipped.
        let (done_tx, done_rx) = oneshot::channel();
        let mut bg = start_bg_save_with_limits(
            &ks,
            Some(&pcfg),
            Some(&mut aof_log),
            0,
            Some(done_tx),
            tiny_limits,
            #[cfg(feature = "protobuf")]
            None,
        )
        .unwrap();
        let big_write = set("big2", &"y".repeat(64));
        assert!(aof_log.append(std::slice::from_ref(&big_write)));
        bg.extend_post_aof([big_write]);
        assert!(bg.compaction_skipped);
        bg.finish_on_shutdown(&ks, Some(&mut aof_log), 0).await;
        done_rx.await.unwrap().expect("BGSAVE should still succeed");
    }
}
