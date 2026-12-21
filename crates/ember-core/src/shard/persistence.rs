//! Shard snapshot writing, serialization, and startup recovery.

use std::collections::VecDeque;
use std::path::Path;
use std::time::Duration;

use compact_str::CompactString;
use ember_persistence::aof::AofRecord;
use ember_persistence::format::FormatError;
use ember_persistence::recovery::{self, RecoveryError, RecoveryResult};
use ember_persistence::snapshot::{self, SnapEntry, SnapValue, SnapshotWriter};
use indexmap::IndexSet;
use tokio::sync::{mpsc, oneshot};
use tracing::{error, info, warn};

use crate::keyspace::{EvictionPolicy, Keyspace};
use crate::types::Value;

use super::{aof, dispatch, ShardPersistenceConfig, ShardResponse};

/// Number of unemitted keys scanned per cooperative chunk during a background snapshot.
const BG_SAVE_CHUNK_SIZE: usize = 256;

/// Bounded number of entry batches in flight between the shard task and the
/// background `spawn_blocking` snapshot writer.
const BG_SAVE_CHANNEL_CAPACITY: usize = 32;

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
                    warn!(shard_id, "{e}");
                    return ShardResponse::Err(format!("ERR {e}"));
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

/// Per-shard state for an in-flight forkless point-in-time background snapshot.
///
/// At snapshot start ($T_0$), every currently live key is inserted into
/// `unemitted`. While the snapshot is active:
/// - Any mutating/deleting command targeting a key still in `unemitted` captures
///   the key's pre-mutation [`SnapEntry`] (and marks it emitted) before mutating
///   the keyspace. `FLUSHDB` captures all remaining unemitted keys first.
/// - Cooperative chunked draining in the shard's `select!` loop pops up to
///   [`BG_SAVE_CHUNK_SIZE`] unemitted keys whenever the bounded writer channel
///   has capacity, keeping normal commands responsive.
/// - All encoding, AES-256-GCM encryption, CRC32, `sync_all`, atomic rename,
///   and parent-directory fsync execute off the shard thread in `spawn_blocking`.
/// - Live mutations still append to the active AOF AND are recorded in
///   `post_snapshot_aof` so completing the snapshot atomically re-anchors the
///   AOF with `[Checkpoint(snapshot_id), ...schema_records, ...post_snapshot_aof]`.
pub(super) struct BgSaveState {
    /// Keys that existed at $T_0$ and have not yet been captured.
    /// `IndexSet` gives O(1) `swap_remove` on CoW writes and O(1) `pop` during
    /// cooperative chunked draining with no duplicate key storage.
    unemitted: IndexSet<CompactString, ahash::RandomState>,
    /// Current batch being accumulated before queuing for the writer.
    batch: Vec<SnapEntry>,
    /// Overflow batches captured synchronously (e.g. during CoW bursts or
    /// `FLUSHDB`) when the bounded channel was temporarily full.
    ready_batches: VecDeque<Vec<SnapEntry>>,
    /// Bounded channel to the `spawn_blocking` writer task. Dropped (`None`)
    /// only after [`SnapshotMsg::Finish`] has been enqueued (or on error).
    writer_tx: Option<mpsc::Sender<SnapshotMsg>>,
    /// True once all entries have been sent but [`SnapshotMsg::Finish`] hit a
    /// full channel and must be sent on the next `ReadyToFeed`.
    finish_pending: bool,
    /// Receives the final `(entry_count, snapshot_id)` or I/O error from the
    /// `spawn_blocking` writer task.
    writer_done: oneshot::Receiver<Result<(u32, u64), FormatError>>,
    /// Protobuf schema registration records captured at $T_0$ (empty when no AOF).
    schema_records: Vec<AofRecord>,
    /// All AOF mutation records applied between $T_0$ and completion ($T_1$).
    post_snapshot_aof: Vec<AofRecord>,
    /// Optional completion notifier supplied by `StartBackgroundSnapshot`.
    done: Option<oneshot::Sender<Result<(), String>>>,
    /// Set once the writer channel closes early due to an I/O error.
    writer_failed: bool,
}

/// Async event driven by the shard's `select!` loop while a background snapshot
/// is in progress.
pub(super) enum BgSaveEvent {
    /// The bounded writer channel has capacity for the next chunk of entries.
    ReadyToFeed,
    /// The bounded writer channel closed early because the writer task exited.
    WriterChannelClosed,
    /// The background writer task finished.
    Completed(Result<Result<(u32, u64), FormatError>, oneshot::error::RecvError>),
}

/// Starts a forkless point-in-time background snapshot on this shard.
///
/// Captures the live key set (and protobuf schemas when AOF is active) and
/// spawns the `spawn_blocking` writer task, returning immediately without
/// performing any disk I/O or encryption on the shard thread.
pub(super) fn start_bg_save(
    keyspace: &Keyspace,
    persistence: Option<&ShardPersistenceConfig>,
    has_aof: bool,
    shard_id: u16,
    done: Option<oneshot::Sender<Result<(), String>>>,
    #[cfg(feature = "protobuf")] schema_registry: Option<&crate::schema::SharedSchemaRegistry>,
) -> Result<BgSaveState, String> {
    let Some(pcfg) = persistence else {
        return Err("ERR persistence not configured".into());
    };

    let schema_records = collect_schema_records(
        has_aof,
        shard_id,
        #[cfg(feature = "protobuf")]
        schema_registry,
    )?;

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
            #[cfg(feature = "encryption")]
            encryption_key.as_ref(),
            &mut writer_rx,
        );
        let _ = done_tx.send(result);
    });

    let mut state = BgSaveState {
        unemitted,
        batch: Vec::new(),
        ready_batches: VecDeque::new(),
        writer_tx: Some(writer_tx),
        finish_pending: false,
        writer_done: done_rx,
        schema_records,
        post_snapshot_aof: Vec::new(),
        done,
        writer_failed: false,
    };
    // Empty keyspace: enqueue Finish immediately so the writer finalizes.
    state.finish_feeding_if_done();
    Ok(state)
}

/// Runs on Tokio's blocking thread pool: receives entry batches over `rx`,
/// encodes/encrypts them into a temp snapshot file, and only fsyncs and
/// atomically renames into `path` after receiving [`SnapshotMsg::Finish`].
fn run_snapshot_writer(
    path: &Path,
    shard_id: u16,
    #[cfg(feature = "encryption")] encryption_key: Option<
        &ember_persistence::encryption::EncryptionKey,
    >,
    rx: &mut mpsc::Receiver<SnapshotMsg>,
) -> Result<(u32, u64), FormatError> {
    #[cfg(feature = "encryption")]
    let mut writer = if let Some(key) = encryption_key {
        SnapshotWriter::create_encrypted(path, shard_id, key)?
    } else {
        SnapshotWriter::create(path, shard_id)?
    };
    #[cfg(not(feature = "encryption"))]
    let mut writer = SnapshotWriter::create(path, shard_id)?;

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
        // Channel closed without an explicit Finish (shard cancelled or panicked).
        // Dropping `writer` invokes `TempGuard` to remove `.snap.tmp` while
        // preserving any existing live `.snap` file intact.
        return Err(FormatError::Io(std::io::Error::new(
            std::io::ErrorKind::BrokenPipe,
            "background snapshot aborted before completion",
        )));
    }

    let snapshot_id = writer.finish()?;
    Ok((count, snapshot_id))
}

impl BgSaveState {
    /// Pre-mutation CoW hook for a single key.
    ///
    /// If `key` was live at $T_0$ and has not yet been emitted, removes it from
    /// `unemitted` and captures its current (pre-mutation) live entry into the
    /// outgoing batch. Always removes `key` from `unemitted` even if it expired
    /// since $T_0$ so a subsequent write recreating `key` can never leak into
    /// the $T_0$ snapshot.
    #[inline]
    pub(super) fn capture_key(&mut self, key: &str, keyspace: &Keyspace) {
        if self.writer_failed || !self.unemitted.swap_remove(key) {
            return;
        }
        if let Some((value, expires_at_ms)) = keyspace.get_live_entry_ref(key) {
            self.push_entry(to_snap_entry(key, value, expires_at_ms));
        }
        self.finish_feeding_if_done();
    }

    /// Captures a detached entry that was just evicted by LRU during a write.
    pub(super) fn capture_evicted_entry(&mut self, key: &str, value: &Value, expires_at_ms: u64) {
        if self.writer_failed || !self.unemitted.swap_remove(key) {
            return;
        }
        if !crate::time::is_expired(expires_at_ms) {
            self.push_entry(to_snap_entry(key, value, expires_at_ms));
        }
    }

    /// Captures every remaining unemitted key before a `FLUSHDB` / `FLUSHDB ASYNC`.
    pub(super) fn capture_all(&mut self, keyspace: &Keyspace) {
        if self.writer_failed || self.unemitted.is_empty() {
            return;
        }
        let keys: Vec<CompactString> = self.unemitted.drain(..).collect();
        for key in keys {
            if self.writer_failed {
                break;
            }
            if let Some((value, expires_at_ms)) = keyspace.get_live_entry_ref(key.as_str()) {
                self.push_entry(to_snap_entry(key.as_str(), value, expires_at_ms));
            }
        }
        self.flush_batch();
        self.finish_feeding_if_done();
    }

    /// Cooperatively feeds one batch (up to [`BG_SAVE_CHUNK_SIZE`] entries) to
    /// the background writer when the channel has capacity.
    pub(super) fn feed_chunk(&mut self, keyspace: &Keyspace) {
        if self.writer_failed {
            return;
        }
        if self.finish_pending {
            self.try_send_finish();
            return;
        }
        if let Some(batch) = self.ready_batches.pop_front() {
            self.try_send_or_requeue_front(batch);
            self.finish_feeding_if_done();
            return;
        }

        let limit = BG_SAVE_CHUNK_SIZE.saturating_sub(self.batch.len());
        for _ in 0..limit {
            let Some(key) = self.unemitted.pop() else {
                break;
            };
            if let Some((value, expires_at_ms)) = keyspace.get_live_entry_ref(key.as_str()) {
                self.batch
                    .push(to_snap_entry(key.as_str(), value, expires_at_ms));
            }
        }

        if !self.batch.is_empty() {
            let batch = std::mem::take(&mut self.batch);
            self.try_send_or_requeue_front(batch);
        }
        self.finish_feeding_if_done();
    }

    /// Called when the writer channel closed early (writer exited with an error).
    pub(super) fn on_writer_channel_closed(&mut self) {
        self.writer_failed = true;
        self.finish_pending = false;
        self.writer_tx = None;
        self.unemitted.clear();
        self.batch.clear();
        self.ready_batches.clear();
    }

    /// Appends a single AOF record to the post-$T_0$ delta buffer and returns
    /// its index (for rollback if a held blocking-pop delivery is cancelled).
    pub(super) fn push_post_aof_record(&mut self, record: AofRecord) -> usize {
        let idx = self.post_snapshot_aof.len();
        self.post_snapshot_aof.push(record);
        idx
    }

    /// Appends an iterator of AOF records to the post-$T_0$ delta buffer.
    pub(super) fn extend_post_aof(&mut self, records: impl IntoIterator<Item = AofRecord>) {
        self.post_snapshot_aof.extend(records);
    }

    /// Removes a rolled-back post-snapshot AOF record by index (must be called
    /// in strictly descending index order when cancelling held deliveries).
    pub(super) fn remove_post_aof_at(&mut self, idx: usize) {
        if idx < self.post_snapshot_aof.len() {
            self.post_snapshot_aof.remove(idx);
        }
    }

    /// Finishes feeding all remaining entries asynchronously during graceful
    /// shard shutdown, sends [`SnapshotMsg::Finish`], and awaits the writer task.
    pub(super) async fn finish_on_shutdown(
        mut self,
        keyspace: &Keyspace,
        aof: Option<&mut aof::AofLog>,
        shard_id: u16,
    ) {
        if !self.writer_failed {
            if let Some(tx) = self.writer_tx.take() {
                while let Some(batch) = self.ready_batches.pop_front() {
                    if tx.send(SnapshotMsg::Batch(batch)).await.is_err() {
                        self.on_writer_channel_closed();
                        break;
                    }
                }
                while !self.writer_failed && !self.unemitted.is_empty() {
                    let limit = BG_SAVE_CHUNK_SIZE.saturating_sub(self.batch.len());
                    for _ in 0..limit {
                        let Some(key) = self.unemitted.pop() else {
                            break;
                        };
                        if let Some((value, expires_at_ms)) =
                            keyspace.get_live_entry_ref(key.as_str())
                        {
                            self.batch
                                .push(to_snap_entry(key.as_str(), value, expires_at_ms));
                        }
                    }
                    if !self.batch.is_empty() {
                        let batch = std::mem::take(&mut self.batch);
                        if tx.send(SnapshotMsg::Batch(batch)).await.is_err() {
                            self.on_writer_channel_closed();
                            break;
                        }
                    }
                }
                if !self.writer_failed && !self.batch.is_empty() {
                    let batch = std::mem::take(&mut self.batch);
                    if tx.send(SnapshotMsg::Batch(batch)).await.is_err() {
                        self.on_writer_channel_closed();
                    }
                }
                if !self.writer_failed && tx.send(SnapshotMsg::Finish).await.is_err() {
                    self.on_writer_channel_closed();
                }
                drop(tx);
            }
        }
        let result = (&mut self.writer_done).await;
        complete_bg_save(self, result, aof, shard_id);
    }

    fn push_entry(&mut self, entry: SnapEntry) {
        self.batch.push(entry);
        if self.batch.len() >= BG_SAVE_CHUNK_SIZE {
            self.flush_batch();
        }
    }

    fn flush_batch(&mut self) {
        if self.batch.is_empty() {
            return;
        }
        let batch = std::mem::take(&mut self.batch);
        if self.ready_batches.is_empty() {
            if let Some(ref tx) = self.writer_tx {
                match tx.try_send(SnapshotMsg::Batch(batch)) {
                    Ok(()) => {}
                    Err(mpsc::error::TrySendError::Full(SnapshotMsg::Batch(batch))) => {
                        self.ready_batches.push_back(batch);
                    }
                    Err(mpsc::error::TrySendError::Full(SnapshotMsg::Finish)) => {}
                    Err(mpsc::error::TrySendError::Closed(_)) => {
                        self.on_writer_channel_closed();
                    }
                }
            }
        } else {
            self.ready_batches.push_back(batch);
        }
    }

    fn try_send_or_requeue_front(&mut self, batch: Vec<SnapEntry>) {
        let Some(ref tx) = self.writer_tx else {
            return;
        };
        match tx.try_send(SnapshotMsg::Batch(batch)) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(SnapshotMsg::Batch(batch))) => {
                self.ready_batches.push_front(batch);
            }
            Err(mpsc::error::TrySendError::Full(SnapshotMsg::Finish)) => {}
            Err(mpsc::error::TrySendError::Closed(_)) => {
                self.on_writer_channel_closed();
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
                self.on_writer_channel_closed();
            }
        }
    }
}

/// Awaits the next background snapshot event (either channel capacity to feed
/// the next chunk, early channel close, or writer task completion).
///
/// Cancel-safe: dropping the returned future when another `select!` branch
/// wins leaves both `writer_tx` and `writer_done` intact.
pub(super) async fn next_bg_save_event(bg: &mut BgSaveState) -> BgSaveEvent {
    let writer_tx = bg.writer_tx.as_ref();
    let writer_done = &mut bg.writer_done;

    match writer_tx {
        Some(tx) => {
            tokio::select! {
                res = writer_done => BgSaveEvent::Completed(res),
                permit = tx.reserve() => match permit {
                    Ok(_permit) => BgSaveEvent::ReadyToFeed,
                    Err(_) => BgSaveEvent::WriterChannelClosed,
                },
            }
        }
        None => BgSaveEvent::Completed(writer_done.await),
    }
}

/// Finalizes a background snapshot once the writer task resolves.
///
/// On writer success, atomically resets the AOF with the new `snapshot_id`,
/// any T_0 protobuf schemas, and every post-snapshot mutation recorded in
/// `post_snapshot_aof`. On writer error, the existing snapshot and AOF remain
/// untouched.
pub(super) fn complete_bg_save(
    bg: BgSaveState,
    result: Result<Result<(u32, u64), FormatError>, oneshot::error::RecvError>,
    aof: Option<&mut aof::AofLog>,
    shard_id: u16,
) {
    let BgSaveState {
        schema_records,
        post_snapshot_aof,
        done,
        ..
    } = bg;

    let outcome: Result<(), String> = match result {
        Ok(Ok((count, snapshot_id))) => {
            let aof_res = if let Some(aof) = aof {
                let initial_records = if schema_records.is_empty() {
                    post_snapshot_aof
                } else {
                    let mut combined = schema_records;
                    combined.extend(post_snapshot_aof);
                    combined
                };
                aof.reset_after_snapshot(snapshot_id, &initial_records)
            } else {
                Ok(())
            };
            match aof_res {
                Ok(()) => {
                    info!(shard_id, entries = count, "background snapshot written");
                    Ok(())
                }
                Err(e) => {
                    warn!(shard_id, "{e}");
                    Err(format!("ERR {e}"))
                }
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

    if let Some(tx) = done {
        let _ = tx.send(outcome);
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
            use crate::types::vector::{
                DistanceMetric, QuantizationType, VectorIndexConfig, VectorSet,
            };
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
            let config = VectorIndexConfig {
                metric: DistanceMetric::from_u8(metric),
                quantization: QuantizationType::from_u8(quantization),
                connectivity: connectivity as usize,
                expansion_add: expansion_add as usize,
            };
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
    #[cfg(feature = "encryption")]
    let mut writer = if let Some(key) = encryption_key {
        SnapshotWriter::create_encrypted(path, shard_id, key)?
    } else {
        SnapshotWriter::create(path, shard_id)?
    };
    #[cfg(not(feature = "encryption"))]
    let mut writer = SnapshotWriter::create(path, shard_id)?;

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
}
