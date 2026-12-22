//! AOF record translation, buffered AOF writer state, and replication log batching.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use ember_persistence::aof::{AofRecord, AofRewriteTarget, AofWriter, FsyncPolicy, StagedAof};
use ember_persistence::format::FormatError;
use ember_protocol::command::BitOpKind;
use smallvec::SmallVec;
use tokio::sync::broadcast;
use tracing::{error, info, warn};

use crate::keyspace::{InsertPosition, SetCondition};
use crate::types::sorted_set::ZAddFlags;

use super::request::LInsertRequest;
#[cfg(feature = "protobuf")]
use super::request::ProtoSetRequest;
#[cfg(feature = "vector")]
use super::request::VAddRequest;
use super::{ReplicationEvent, ShardRequest};

/// Inline buffer for AOF records produced by a single command.
/// Nearly all commands emit 0 or 1 record, avoiding heap allocation.
pub(super) type AofBatch = SmallVec<[AofRecord; 1]>;

/// Returns the unix time in milliseconds at which a TTL starting now expires.
///
/// The AOF stores expiries as absolute deadlines rather than relative
/// durations so replay after a restart never extends a key's lifetime.
pub(super) fn deadline_after(ttl: Duration) -> u64 {
    let ttl_ms = ttl.as_millis().min(u64::MAX as u128) as u64;
    ember_persistence::aof::unix_now_ms().saturating_add(ttl_ms)
}

/// Builds a `Pexpireat` record expiring `ttl` from now.
pub(super) fn expire_at(key: String, ttl: Duration) -> AofRecord {
    AofRecord::Pexpireat {
        key,
        timestamp_ms: deadline_after(ttl),
    }
}

/// Builds the `Set` or `SetExpireAt` AOF record for a successful `SET`.
pub(super) fn set_record(key: String, value: Bytes, expire: Option<Duration>) -> AofRecord {
    match expire {
        Some(ttl) => AofRecord::SetExpireAt {
            key,
            value,
            timestamp_ms: deadline_after(ttl),
        },
        None => AofRecord::Set {
            key,
            value,
            expire_ms: -1,
        },
    }
}

/// Converts a millisecond expiry field to `Option<Duration>`.
/// Non-positive values (such as `-1`) mean no expiry.
fn expire_from_ms(ms: i64) -> Option<Duration> {
    (ms > 0).then(|| Duration::from_millis(ms as u64))
}

/// Converts an [`AofRecord`] by value into the [`ShardRequest`] that repeats
/// its write, moving owned keys and payloads without cloning.
///
/// Used by both startup AOF replay and replica stream application. Returns
/// `None` only for file-local records that have no keyspace action
/// ([`AofRecord::Checkpoint`]) or malformed records (such as an invalid
/// `BitOp` opcode byte).
pub fn from_aof_record(record: AofRecord) -> Option<ShardRequest> {
    match record {
        AofRecord::Set {
            key,
            value,
            expire_ms,
        } => Some(ShardRequest::Set {
            key,
            value,
            expire: expire_from_ms(expire_ms),
            condition: SetCondition::Always,
        }),
        AofRecord::SetExpireAt {
            key,
            value,
            timestamp_ms,
        } => Some(ShardRequest::Set {
            key,
            value,
            // A deadline already past stores the key expired. Startup replay
            // holds expiry until the end in case a later record extends it.
            expire: Some(Duration::from_millis(
                ember_persistence::aof::ms_until(timestamp_ms).unwrap_or(0),
            )),
            condition: SetCondition::Always,
        }),
        AofRecord::Del { key } => Some(ShardRequest::Del { key }),
        AofRecord::Expire { key, seconds } => Some(ShardRequest::Expire { key, seconds }),
        AofRecord::LPush { key, values } => Some(ShardRequest::LPush { key, values }),
        AofRecord::RPush { key, values } => Some(ShardRequest::RPush { key, values }),
        AofRecord::LPop { key } => Some(ShardRequest::LPop { key }),
        AofRecord::RPop { key } => Some(ShardRequest::RPop { key }),
        AofRecord::LSet { key, index, value } => Some(ShardRequest::LSet { key, index, value }),
        AofRecord::LTrim { key, start, stop } => Some(ShardRequest::LTrim { key, start, stop }),
        AofRecord::LInsert {
            key,
            before,
            pivot,
            value,
        } => Some(ShardRequest::LInsert(Box::new(LInsertRequest {
            key,
            position: if before {
                InsertPosition::Before
            } else {
                InsertPosition::After
            },
            pivot,
            value,
        }))),
        AofRecord::LRem { key, count, value } => Some(ShardRequest::LRem { key, count, value }),
        AofRecord::ZAdd { key, members } => Some(ShardRequest::ZAdd {
            key,
            members,
            flags: ZAddFlags::default(),
        }),
        AofRecord::ZRem { key, members } => Some(ShardRequest::ZRem { key, members }),
        AofRecord::Persist { key } => Some(ShardRequest::Persist { key }),
        AofRecord::Pexpire { key, milliseconds } => {
            Some(ShardRequest::Pexpire { key, milliseconds })
        }
        AofRecord::Pexpireat { key, timestamp_ms } => {
            Some(ShardRequest::Pexpireat { key, timestamp_ms })
        }
        AofRecord::Incr { key } => Some(ShardRequest::Incr { key }),
        AofRecord::Decr { key } => Some(ShardRequest::Decr { key }),
        AofRecord::HSet { key, fields } => Some(ShardRequest::HSet { key, fields }),
        AofRecord::HDel { key, fields } => Some(ShardRequest::HDel { key, fields }),
        AofRecord::HIncrBy { key, field, delta } => {
            Some(ShardRequest::HIncrBy { key, field, delta })
        }
        AofRecord::SAdd { key, members } => Some(ShardRequest::SAdd { key, members }),
        AofRecord::SRem { key, members } => Some(ShardRequest::SRem { key, members }),
        AofRecord::IncrBy { key, delta } => Some(ShardRequest::IncrBy { key, delta }),
        AofRecord::DecrBy { key, delta } => Some(ShardRequest::DecrBy { key, delta }),
        AofRecord::Append { key, value } => Some(ShardRequest::Append { key, value }),
        AofRecord::SetRange { key, offset, value } => {
            Some(ShardRequest::SetRange { key, offset, value })
        }
        AofRecord::SetBit { key, offset, value } => {
            Some(ShardRequest::SetBit { key, offset, value })
        }
        AofRecord::BitOp { op, dest, keys } => {
            let Ok(op) = BitOpKind::try_from(op) else {
                warn!(op, "ignoring AOF BitOp record with invalid op byte");
                return None;
            };
            Some(ShardRequest::BitOp { op, dest, keys })
        }
        AofRecord::Rename { key, newkey } => Some(ShardRequest::Rename { key, newkey }),
        AofRecord::Copy {
            source,
            destination,
            replace,
        } => Some(ShardRequest::Copy {
            source,
            destination,
            replace,
        }),
        AofRecord::FlushAll => Some(ShardRequest::FlushDb),
        AofRecord::Checkpoint { .. } => None,
        AofRecord::Restore { key, ttl_ms, data } => Some(ShardRequest::ReplicateRestoreKey {
            key,
            ttl: (ttl_ms > 0).then(|| Duration::from_millis(ttl_ms)),
            data,
        }),
        #[cfg(feature = "vector")]
        AofRecord::VAdd {
            key,
            element,
            vector,
            metric,
            quantization,
            connectivity,
            expansion_add,
        } => Some(ShardRequest::VAdd(Box::new(VAddRequest {
            key,
            element,
            vector,
            metric,
            quantization,
            connectivity,
            expansion_add,
        }))),
        #[cfg(feature = "vector")]
        AofRecord::VRem { key, element } => Some(ShardRequest::VRem { key, element }),
        #[cfg(feature = "protobuf")]
        AofRecord::ProtoSet {
            key,
            type_name,
            data,
            expire_ms,
        } => Some(ShardRequest::ProtoSet(Box::new(ProtoSetRequest {
            key,
            type_name,
            data,
            expire: expire_from_ms(expire_ms),
            condition: SetCondition::Always,
        }))),
        #[cfg(feature = "protobuf")]
        AofRecord::ProtoRegister { name, descriptor } => {
            Some(ShardRequest::ProtoRegisterAof { name, descriptor })
        }
        AofRecord::PfAdd { key, elements } => Some(ShardRequest::PfAdd { key, elements }),
        AofRecord::PfSetRegisters { key, registers } => {
            Some(ShardRequest::PfSetRegisters { key, registers })
        }
    }
}

/// Low-level AOF writer operations, abstracted as a trait so [`AofLog`] can be
/// unit-tested against deterministic fault injection without runtime overhead.
pub(super) trait AofBackend {
    fn needs_rewrite(&self) -> bool;
    fn needs_rekey(&self) -> bool;
    fn is_frame_limit_reached(&self) -> bool;
    fn write_records(&mut self, records: &[AofRecord]) -> Result<(), FormatError>;
    fn flush(&mut self) -> Result<(), FormatError>;
    fn sync(&mut self) -> Result<(), FormatError>;
    fn sync_all(&mut self) -> Result<(), FormatError>;
    fn truncate_with_records(
        &mut self,
        snapshot_id: u64,
        initial_records: &[AofRecord],
    ) -> Result<(), FormatError>;
}

impl AofBackend for AofWriter {
    fn needs_rewrite(&self) -> bool {
        AofWriter::needs_rewrite(self)
    }

    fn needs_rekey(&self) -> bool {
        AofWriter::needs_rekey(self)
    }

    fn is_frame_limit_reached(&self) -> bool {
        AofWriter::is_frame_limit_reached(self)
    }

    fn write_records(&mut self, records: &[AofRecord]) -> Result<(), FormatError> {
        AofWriter::write_records(self, records)
    }

    fn flush(&mut self) -> Result<(), FormatError> {
        AofWriter::flush(self)
    }

    fn sync(&mut self) -> Result<(), FormatError> {
        AofWriter::sync(self)
    }

    fn sync_all(&mut self) -> Result<(), FormatError> {
        AofWriter::sync_all(self)
    }

    fn truncate_with_records(
        &mut self,
        snapshot_id: u64,
        initial_records: &[AofRecord],
    ) -> Result<(), FormatError> {
        AofWriter::truncate_with_records(self, snapshot_id, initial_records)
    }
}

/// The shard's AOF writer and durability failure state.
///
/// Records reach the file in three steps: [`append`](Self::append) encodes
/// records into memory, [`flush`](Self::flush) writes buffered bytes to the OS
/// at the end of a burst, and [`tick`](Self::tick) calls `fdatasync` once per
/// second under `EverySec`. Under `Always`, `append` flushes and fsyncs
/// immediately.
///
/// Write failures and sync failures are tracked independently:
/// - A vacuous `flush()` with no pending bytes never clears any failure.
/// - A real `flush()` clears `write_errors` only, never `sync_errors`.
/// - Once `sync()` fails (`fsyncgate`), `sync_failed_latched` is latched until
///   [`reset_after_snapshot`](Self::reset_after_snapshot) atomically replaces
///   the AOF file, because on Linux a subsequent `fsync()` on the same fd can
///   return `Ok(())` after the kernel has discarded dirty page-cache buffers.
pub(super) struct AofLog<W = AofWriter> {
    writer: W,
    policy: FsyncPolicy,
    shard_id: u16,
    /// Whether records have been encoded into the writer's buffer (or a prior
    /// flush failed) and must be flushed to the OS.
    has_pending: bool,
    /// Consecutive failed write/flush operations.
    write_errors: u32,
    /// Consecutive failed fsync operations.
    sync_errors: u32,
    /// Latched on any `sync()` failure (Linux fsyncgate). Cleared only by a
    /// successful [`reset_after_snapshot`](Self::reset_after_snapshot).
    sync_failed_latched: bool,
    /// Test-only hook to deterministically fail the next `flush()` call once.
    #[cfg(test)]
    pub(super) fail_next_flush: bool,
    /// Test-only hook to deterministically fail every `flush()` call.
    #[cfg(test)]
    pub(super) fail_all_flushes: bool,
    /// Test-only hook to simulate an encrypted AOF that hit `MAX_ENCRYPTED_FRAMES`.
    #[cfg(test)]
    pub(super) force_frame_limit_reached: bool,
}

impl<W: AofBackend> AofLog<W> {
    pub(super) fn new(writer: W, policy: FsyncPolicy, shard_id: u16) -> Self {
        Self {
            writer,
            policy,
            shard_id,
            has_pending: false,
            write_errors: 0,
            sync_errors: 0,
            sync_failed_latched: false,
            #[cfg(test)]
            fail_next_flush: false,
            #[cfg(test)]
            fail_all_flushes: false,
            #[cfg(test)]
            force_frame_limit_reached: false,
        }
    }

    /// Whether any write, sync, or encrypted frame-limit failure is active.
    /// Writes are rejected while true.
    pub(super) fn failing(&self) -> bool {
        self.write_errors > 0 || self.sync_errors > 0 || self.cannot_append()
    }

    /// Whether records are buffered in the writer awaiting a flush to the OS.
    pub(super) fn has_pending(&self) -> bool {
        self.has_pending
    }

    /// Whether an earlier `sync()` failure is latched (Linux fsyncgate),
    /// blocking all writes until the AOF file is atomically replaced.
    pub(super) fn is_sync_failed_latched(&self) -> bool {
        self.sync_failed_latched
    }

    /// Whether the underlying encrypted AOF has reached `MAX_ENCRYPTED_FRAMES`
    /// and cannot accept further writes until atomically replaced.
    pub(super) fn is_frame_limit_reached(&self) -> bool {
        #[cfg(test)]
        if self.force_frame_limit_reached {
            return true;
        }
        self.writer.is_frame_limit_reached()
    }

    /// Whether appending to the live AOF fd is permanently impossible until
    /// atomic replacement via snapshot + compaction (either a latched `sync()`
    /// failure or an exhausted encrypted frame counter).
    pub(super) fn cannot_append(&self) -> bool {
        self.sync_failed_latched || self.is_frame_limit_reached()
    }

    /// Whether the underlying AOF file requires a snapshot rewrite before appending.
    pub(super) fn needs_rewrite(&self) -> bool {
        self.writer.needs_rewrite()
    }

    /// Whether the underlying encrypted AOF has reached its rekey threshold
    /// and should be rotated via a snapshot + truncate.
    pub(super) fn needs_rekey(&self) -> bool {
        self.writer.needs_rekey()
    }

    /// Queues `records`, and under `FsyncPolicy::Always` flushes and fsyncs them
    /// immediately. Returns `true` if durability matches the configured policy.
    pub(super) fn append(&mut self, records: &[AofRecord]) -> bool {
        if records.is_empty() {
            return true;
        }
        if self.cannot_append() {
            return false;
        }
        if let Err(e) = self.writer.write_records(records) {
            self.record_write_error(&e);
            return false;
        }
        self.has_pending = true;
        if self.policy == FsyncPolicy::Always {
            if let Err(e) = self.writer.flush() {
                self.record_write_error(&e);
                return false;
            }
            self.has_pending = false;
            self.clear_write_errors();

            if let Err(e) = self.writer.sync() {
                self.record_sync_error(&e);
                return false;
            }
            self.clear_sync_errors();
            return true;
        }
        // If `write_records` just wrote the final allowed encrypted frame, this
        // write itself succeeded and must flush cleanly; subsequent writes will
        // observe `failing() == true` and be rejected before mutating memory.
        self.write_errors == 0 && self.sync_errors == 0 && !self.sync_failed_latched
    }

    /// Durably anchors the live AOF at T0 of a forkless background snapshot by
    /// writing `[Checkpoint(snapshot_id), ...schema_records]`, flushing, and
    /// calling `sync_all()`.
    ///
    /// Running this before any post-T0 writes and before `.snap.tmp` is renamed
    /// guarantees that a crash or failed AOF compaction after `.snap` rename
    /// still recovers every post-T0 write and schema from the live AOF.
    pub(super) fn anchor_bg_save(
        &mut self,
        snapshot_id: u64,
        schema_records: &[AofRecord],
    ) -> Result<(), FormatError> {
        if self.cannot_append() {
            return Err(FormatError::Io(std::io::Error::other(
                if self.sync_failed_latched {
                    "aof sync failure latched"
                } else {
                    "encrypted aof frame limit reached"
                },
            )));
        }
        let mut records = Vec::with_capacity(1 + schema_records.len());
        records.push(AofRecord::Checkpoint { snapshot_id });
        records.extend_from_slice(schema_records);

        if let Err(e) = self.writer.write_records(&records) {
            self.record_write_error(&e);
            return Err(e);
        }
        self.has_pending = true;

        #[cfg(test)]
        if self.fail_all_flushes || std::mem::take(&mut self.fail_next_flush) {
            let e = FormatError::Io(std::io::Error::other("simulated aof flush failure"));
            self.record_write_error(&e);
            return Err(e);
        }

        if let Err(e) = self.writer.flush() {
            self.record_write_error(&e);
            return Err(e);
        }
        self.has_pending = false;
        self.clear_write_errors();

        if let Err(e) = self.writer.sync_all() {
            self.record_sync_error(&e);
            return Err(e);
        }
        self.clear_sync_errors();
        Ok(())
    }

    /// Writes pending buffered records to the OS.
    ///
    /// When nothing is pending, this is a no-op that leaves error state intact
    /// (preventing a read-only burst from clearing a prior sync failure).
    pub(super) fn flush(&mut self) -> bool {
        if !self.has_pending {
            return self.write_errors == 0 && self.sync_errors == 0 && !self.sync_failed_latched;
        }
        #[cfg(test)]
        if self.fail_all_flushes || std::mem::take(&mut self.fail_next_flush) {
            let e = FormatError::Io(std::io::Error::other("simulated aof flush failure"));
            self.record_write_error(&e);
            return false;
        }
        match self.writer.flush() {
            Ok(()) => {
                self.has_pending = false;
                self.clear_write_errors();
                self.write_errors == 0 && self.sync_errors == 0 && !self.sync_failed_latched
            }
            Err(e) => {
                // Pending bytes remain buffered in the writer for retry.
                self.record_write_error(&e);
                false
            }
        }
    }

    /// Runs on the periodic fsync tick: flushes pending write errors and fsyncs
    /// under `EverySec`.
    ///
    /// If `sync_failed_latched` is set, does NOT call `sync()` or clear errors
    /// (Linux fsyncgate: dirty pages were already dropped by the kernel). Only
    /// [`reset_after_snapshot`](Self::reset_after_snapshot) can clear the latch.
    pub(super) fn tick(&mut self) {
        if self.sync_failed_latched {
            return;
        }
        if self.policy == FsyncPolicy::EverySec || self.write_errors > 0 {
            let flushed_pending = if self.has_pending {
                match self.writer.flush() {
                    Ok(()) => {
                        self.has_pending = false;
                        self.clear_write_errors();
                        true
                    }
                    Err(e) => {
                        self.record_write_error(&e);
                        return;
                    }
                }
            } else {
                false
            };
            if self.policy == FsyncPolicy::EverySec
                || (self.policy == FsyncPolicy::Always && flushed_pending)
            {
                match self.writer.sync() {
                    Ok(()) => {
                        self.clear_sync_errors();
                    }
                    Err(e) => self.record_sync_error(&e),
                }
            }
        }
    }

    /// Atomically replaces the AOF with a checkpoint referencing `snapshot_id`
    /// followed by `post_truncate` records (e.g. protobuf schemas), synced into
    /// `.aof.tmp` before rename.
    ///
    /// On success, clears any write/sync failure including `sync_failed_latched`.
    /// If truncation fails, appends a fallback checkpoint to the existing AOF
    /// so recovery still skips records already present in the snapshot.
    pub(super) fn reset_after_snapshot(
        &mut self,
        snapshot_id: u64,
        post_truncate: &[AofRecord],
    ) -> Result<(), FormatError> {
        if let Err(e) = self
            .writer
            .truncate_with_records(snapshot_id, post_truncate)
        {
            let mut fallback_records = Vec::with_capacity(1 + post_truncate.len());
            fallback_records.push(AofRecord::Checkpoint { snapshot_id });
            fallback_records.extend_from_slice(post_truncate);

            if let Err(cp_err) = self.writer.write_records(&fallback_records) {
                warn!(
                    shard_id = self.shard_id,
                    "aof checkpoint after snapshot failed: {cp_err}"
                );
            } else {
                self.has_pending = true;
                match self.writer.flush() {
                    Ok(()) => {
                        self.has_pending = false;
                        if let Err(sync_err) = self.writer.sync_all() {
                            warn!(
                                shard_id = self.shard_id,
                                "aof checkpoint sync after snapshot failed: {sync_err}"
                            );
                            self.record_sync_error(&sync_err);
                        }
                    }
                    Err(flush_err) => {
                        warn!(
                            shard_id = self.shard_id,
                            "aof checkpoint flush after snapshot failed: {flush_err}"
                        );
                    }
                }
            }
            self.record_write_error(&e);
            return Err(e);
        }

        self.has_pending = false;
        self.sync_failed_latched = false;
        #[cfg(test)]
        {
            self.force_frame_limit_reached = false;
        }
        self.clear_all_errors();
        Ok(())
    }

    fn total_errors(&self) -> u32 {
        self.write_errors.saturating_add(self.sync_errors)
    }

    fn record_write_error(&mut self, err: &FormatError) {
        self.write_errors = self.write_errors.saturating_add(1);
        self.log_error("write", err);
    }

    fn record_sync_error(&mut self, err: &FormatError) {
        self.sync_failed_latched = true;
        self.sync_errors = self.sync_errors.saturating_add(1);
        self.log_error("sync", err);
    }

    fn log_error(&self, op: &str, err: &FormatError) {
        let total = self.total_errors();
        if total == 1 || total.is_multiple_of(1000) {
            error!(
                shard_id = self.shard_id,
                consecutive_errors = total,
                "aof {op} failed, rejecting writes until it works again: {err}"
            );
        }
    }

    fn clear_write_errors(&mut self) {
        let missed = self.write_errors;
        if missed > 0 {
            self.write_errors = 0;
            if !self.failing() {
                self.log_recovered(missed);
            }
        }
    }

    fn clear_sync_errors(&mut self) {
        let missed = self.sync_errors;
        if missed > 0 {
            self.sync_errors = 0;
            if !self.failing() {
                self.log_recovered(missed);
            }
        }
    }

    fn clear_all_errors(&mut self) {
        let missed = self.total_errors();
        if missed > 0 {
            self.write_errors = 0;
            self.sync_errors = 0;
            self.log_recovered(missed);
        }
    }

    fn log_recovered(&self, missed_errors: u32) {
        info!(
            shard_id = self.shard_id,
            missed_errors, "aof writes recovered, accepting writes again"
        );
    }
}

impl AofLog<AofWriter> {
    /// Returns a sendable target for staging a compacted replacement AOF off
    /// the shard thread in `spawn_blocking`.
    pub(super) fn rewrite_target(&self) -> AofRewriteTarget {
        self.writer.rewrite_target()
    }

    /// Atomically installs a pre-staged `.aof.tmp` replacement file (appending
    /// any final `tail_records` that arrived while staging ran off-thread).
    ///
    /// On success, clears all pending write/sync errors including
    /// `sync_failed_latched`. On failure, leaves the live AOF untouched (which
    /// is already anchored at T0 for background snapshots).
    pub(super) fn install_staged(
        &mut self,
        staged: StagedAof,
        tail_records: &[AofRecord],
    ) -> Result<(), FormatError> {
        self.writer.install_staged(staged, tail_records)?;
        self.has_pending = false;
        self.sync_failed_latched = false;
        #[cfg(test)]
        {
            self.force_frame_limit_reached = false;
        }
        self.clear_all_errors();
        Ok(())
    }
}

/// Collects a shard's replication records during a burst and publishes them to
/// replicas as a single [`ReplicationEvent`] at the end of the burst.
pub(super) struct ReplicationLog {
    tx: broadcast::Sender<ReplicationEvent>,
    /// Shard-local offset of the last record pushed (single writer).
    local_offset: u64,
    /// Published offset shared with [`ShardHandle`](super::ShardHandle) for `WAIT`.
    shared_offset: Arc<AtomicU64>,
    pending: Vec<AofRecord>,
    shard_id: u16,
}

impl ReplicationLog {
    pub(super) fn new(
        tx: broadcast::Sender<ReplicationEvent>,
        shared_offset: Arc<AtomicU64>,
        shard_id: u16,
    ) -> Self {
        let local_offset = shared_offset.load(Ordering::Relaxed);
        Self {
            tx,
            local_offset,
            shared_offset,
            pending: Vec::new(),
            shard_id,
        }
    }

    /// Returns the offset of the last record pushed.
    pub(super) fn offset(&self) -> u64 {
        self.local_offset
    }

    /// Returns whether any replication records are buffered for the current burst.
    pub(super) fn has_pending(&self) -> bool {
        !self.pending.is_empty()
    }

    /// Appends records from one mutation, advancing the published offset once.
    pub(super) fn push(&mut self, records: impl IntoIterator<Item = AofRecord>) {
        let before = self.pending.len();
        self.pending.extend(records);
        let added = (self.pending.len() - before) as u64;
        if added > 0 {
            self.local_offset += added;
            self.shared_offset
                .store(self.local_offset, Ordering::Release);
        }
    }

    /// Publishes all records pushed since the last flush as one event.
    pub(super) fn flush(&mut self) {
        if self.pending.is_empty() {
            return;
        }
        if self.tx.receiver_count() == 0 {
            self.pending.clear();
            metrics::counter!("ember_replication_send_failures_total").increment(1);
            return;
        }
        let records: Arc<[AofRecord]> = std::mem::take(&mut self.pending).into();
        let event = ReplicationEvent {
            shard_id: self.shard_id,
            offset: self.local_offset + 1 - records.len() as u64,
            records,
        };
        if self.tx.send(event).is_err() {
            metrics::counter!("ember_replication_send_failures_total").increment(1);
        }
    }

    /// Discards buffered records that were not persisted to the AOF (e.g.
    /// after a burst flush failure), reverting the published offset.
    pub(super) fn discard(&mut self) {
        let dropped = self.pending.len() as u64;
        if dropped > 0 {
            self.pending.clear();
            self.local_offset = self.local_offset.saturating_sub(dropped);
            self.shared_offset
                .store(self.local_offset, Ordering::Release);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io;

    use super::*;

    #[derive(Default)]
    struct MockBackend {
        fail_write: bool,
        fail_write_after: Option<usize>,
        fail_flush: bool,
        fail_sync: bool,
        fail_truncate: bool,
        rekey_needed: bool,
        frame_limit_reached: bool,
        write_calls: usize,
        flush_calls: usize,
        sync_calls: usize,
        sync_all_calls: usize,
        truncate_calls: usize,
        last_snapshot_id: Option<u64>,
        records: Vec<AofRecord>,
    }

    fn io_err() -> FormatError {
        FormatError::Io(io::Error::other("simulated disk failure"))
    }

    impl AofBackend for MockBackend {
        fn needs_rewrite(&self) -> bool {
            false
        }

        fn needs_rekey(&self) -> bool {
            self.rekey_needed
        }

        fn is_frame_limit_reached(&self) -> bool {
            self.frame_limit_reached
        }

        fn write_records(&mut self, records: &[AofRecord]) -> Result<(), FormatError> {
            let orig_len = self.records.len();
            for record in records {
                self.write_calls += 1;
                let limit_hit = self
                    .fail_write_after
                    .is_some_and(|limit| self.write_calls > limit);
                if self.fail_write || limit_hit {
                    self.records.truncate(orig_len);
                    return Err(io_err());
                }
                self.records.push(record.clone());
            }
            Ok(())
        }

        fn flush(&mut self) -> Result<(), FormatError> {
            self.flush_calls += 1;
            if self.fail_flush {
                return Err(io_err());
            }
            Ok(())
        }

        fn sync(&mut self) -> Result<(), FormatError> {
            self.sync_calls += 1;
            if self.fail_flush || self.fail_sync {
                return Err(io_err());
            }
            Ok(())
        }

        fn sync_all(&mut self) -> Result<(), FormatError> {
            self.sync_all_calls += 1;
            if self.fail_flush || self.fail_sync {
                return Err(io_err());
            }
            Ok(())
        }

        fn truncate_with_records(
            &mut self,
            snapshot_id: u64,
            initial_records: &[AofRecord],
        ) -> Result<(), FormatError> {
            self.truncate_calls += 1;
            if self.fail_truncate {
                return Err(io_err());
            }
            self.last_snapshot_id = Some(snapshot_id);
            self.records.clear();
            self.records.extend(initial_records.iter().cloned());
            self.rekey_needed = false;
            self.frame_limit_reached = false;
            Ok(())
        }
    }

    fn sample_del() -> AofRecord {
        AofRecord::Del { key: "k".into() }
    }

    #[test]
    fn from_aof_record_set_roundtrip() {
        let record = AofRecord::Set {
            key: "foo".into(),
            value: Bytes::from("bar"),
            expire_ms: 5000,
        };
        let req = from_aof_record(record).expect("Set should map to ShardRequest");
        match req {
            ShardRequest::Set {
                key,
                value,
                expire,
                condition,
            } => {
                assert_eq!(key, "foo");
                assert_eq!(value, Bytes::from("bar"));
                assert_eq!(expire, Some(Duration::from_millis(5000)));
                assert_eq!(condition, SetCondition::Always);
            }
            other => panic!("expected ShardRequest::Set, got {other:?}"),
        }
    }

    #[test]
    fn from_aof_record_del_and_checkpoint() {
        let req = from_aof_record(AofRecord::Del { key: "gone".into() }).unwrap();
        assert!(matches!(req, ShardRequest::Del { key } if key == "gone"));
        assert!(from_aof_record(AofRecord::Checkpoint { snapshot_id: 42 }).is_none());
    }

    #[test]
    fn from_aof_record_bitop_validates_opcode() {
        for (byte, expected) in [
            (0u8, BitOpKind::And),
            (1, BitOpKind::Or),
            (2, BitOpKind::Xor),
            (3, BitOpKind::Not),
        ] {
            let req = from_aof_record(AofRecord::BitOp {
                op: byte,
                dest: "d".into(),
                keys: vec!["a".into()],
            })
            .unwrap();
            assert!(matches!(req, ShardRequest::BitOp { op, .. } if op == expected));
        }
        assert!(from_aof_record(AofRecord::BitOp {
            op: 99,
            dest: "d".into(),
            keys: vec![],
        })
        .is_none());
    }

    #[test]
    fn aof_log_vacuous_flush_and_tick_do_not_clear_latched_sync_failure() {
        let backend = MockBackend {
            fail_sync: true,
            ..MockBackend::default()
        };
        let mut log = AofLog::new(backend, FsyncPolicy::EverySec, 0);

        // Periodic tick fails sync_data() -> latches fsyncgate.
        log.tick();
        assert!(log.failing());
        assert!(log.sync_failed_latched);
        assert_eq!(log.writer.flush_calls, 0);
        assert_eq!(log.writer.sync_calls, 1);

        // A read-only burst calls flush() with nothing pending: must NOT clear failure.
        assert!(!log.flush());
        assert!(log.failing());
        assert_eq!(log.writer.flush_calls, 0);

        // Even if the underlying disk starts returning Ok on fsync (Linux
        // fsyncgate), tick() must NOT call sync() or clear the latch.
        log.writer.fail_sync = false;
        log.tick();
        assert_eq!(log.writer.sync_calls, 1);
        assert!(log.failing());
        assert!(log.sync_failed_latched);

        // Only a full snapshot + atomic AOF replacement clears the latch.
        log.reset_after_snapshot(1234, &[]).unwrap();
        assert!(!log.failing());
        assert!(!log.sync_failed_latched);
    }

    #[test]
    fn aof_log_flush_failure_retries_and_recovers() {
        let backend = MockBackend {
            fail_flush: true,
            ..MockBackend::default()
        };
        let mut log = AofLog::new(backend, FsyncPolicy::EverySec, 0);

        assert!(log.append(&[sample_del()]));
        assert!(!log.flush());
        assert!(log.failing());
        assert_eq!(log.write_errors, 1);

        // Still failing on retry.
        assert!(!log.flush());
        assert_eq!(log.write_errors, 2);

        // Disk recovers: pending records flush and clear write_errors.
        log.writer.fail_flush = false;
        assert!(log.flush());
        assert!(!log.failing());
    }

    #[test]
    fn aof_log_flush_never_clears_sync_error_when_both_failed() {
        let backend = MockBackend {
            fail_flush: false,
            fail_sync: true,
            ..MockBackend::default()
        };
        let mut log = AofLog::new(backend, FsyncPolicy::EverySec, 0);

        // Trigger sync failure first, latching sync_failed_latched.
        log.tick();
        assert_eq!(log.sync_errors, 1);
        assert!(log.sync_failed_latched);

        // Even after a snapshot truncate fails (write_errors = 1), flush()
        // alone cannot clear the latched sync failure.
        log.writer.fail_truncate = true;
        assert!(log.reset_after_snapshot(77, &[]).is_err());
        assert_eq!(log.write_errors, 1);
        assert!(log.failing());

        // Subsequent healthy snapshot clears both write_errors and sync latch.
        log.writer.fail_truncate = false;
        log.writer.fail_sync = false;
        log.reset_after_snapshot(78, &[]).unwrap();
        assert!(!log.failing());
        assert!(!log.sync_failed_latched);
    }

    #[test]
    fn aof_log_always_policy_sync_failure_latches_until_snapshot() {
        let backend = MockBackend {
            fail_sync: true,
            ..MockBackend::default()
        };
        let mut log = AofLog::new(backend, FsyncPolicy::Always, 0);

        // Flush succeeds, sync fails -> sync_errors = 1, sync_failed_latched = true.
        assert!(!log.append(&[sample_del()]));
        assert!(log.failing());
        assert!(log.sync_failed_latched);
        assert_eq!(log.write_errors, 0);
        assert_eq!(log.sync_errors, 1);

        // Read-only flush and subsequent ticks must NOT reset the latch.
        let flushes_before = log.writer.flush_calls;
        let syncs_before = log.writer.sync_calls;
        assert!(!log.flush());
        assert_eq!(log.writer.flush_calls, flushes_before);
        log.writer.fail_sync = false;
        log.tick();
        assert_eq!(log.writer.sync_calls, syncs_before);
        assert!(log.failing());

        // Only snapshot rewrite clears the latch.
        log.reset_after_snapshot(42, &[]).unwrap();
        assert!(!log.failing());
    }

    #[test]
    fn aof_log_reset_after_snapshot_clears_errors_and_propagates_failures() {
        let backend = MockBackend {
            fail_sync: true,
            ..MockBackend::default()
        };
        let mut log = AofLog::new(backend, FsyncPolicy::EverySec, 0);
        log.tick();
        assert!(log.failing());

        // Snapshot rewrite atomically writes initial records and clears prior errors.
        log.writer.fail_sync = false;
        log.reset_after_snapshot(123, &[sample_del()]).unwrap();
        assert!(!log.failing());
        assert_eq!(log.writer.truncate_calls, 1);
        assert_eq!(log.writer.last_snapshot_id, Some(123));
        assert_eq!(log.writer.records.len(), 1);

        // Truncate failure writes fallback checkpoint + post-truncate records and marks log failing.
        log.writer.fail_truncate = true;
        let err = log.reset_after_snapshot(456, &[]).unwrap_err();
        assert!(matches!(err, FormatError::Io(_)));
        assert!(log.failing());
        assert!(matches!(
            log.writer.records.last(),
            Some(AofRecord::Checkpoint { snapshot_id: 456 })
        ));

        // Non-empty post-truncate delta records are preserved after the fallback checkpoint.
        let delta = [sample_del()];
        let err = log.reset_after_snapshot(789, &delta).unwrap_err();
        assert!(matches!(err, FormatError::Io(_)));
        let tail = &log.writer.records[log.writer.records.len() - 2..];
        assert!(matches!(
            tail[0],
            AofRecord::Checkpoint { snapshot_id: 789 }
        ));
        assert!(matches!(tail[1], AofRecord::Del { ref key } if key == "k"));
    }

    #[test]
    fn replication_log_discard_reverts_buffered_records_and_offset() {
        let (tx, mut rx) = broadcast::channel(8);
        let shared = Arc::new(AtomicU64::new(0));
        let mut log = ReplicationLog::new(tx, Arc::clone(&shared), 0);

        log.push([sample_del(), sample_del()]);
        assert_eq!(log.offset(), 2);
        assert_eq!(shared.load(Ordering::Acquire), 2);

        log.discard();
        assert_eq!(log.offset(), 0);
        assert_eq!(shared.load(Ordering::Acquire), 0);
        log.flush();
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn replication_log_batches_offsets_and_skips_when_no_receivers() {
        let (tx, mut rx) = broadcast::channel(8);
        let shared = Arc::new(AtomicU64::new(0));
        let mut log = ReplicationLog::new(tx.clone(), Arc::clone(&shared), 3);

        log.push([sample_del(), sample_del()]);
        assert_eq!(log.offset(), 2);
        assert_eq!(shared.load(Ordering::Acquire), 2);
        log.flush();

        let event = rx.try_recv().unwrap();
        assert_eq!(event.shard_id, 3);
        assert_eq!(event.offset, 1);
        assert_eq!(event.records.len(), 2);

        // Drop all subscribers: offsets still advance, flush clears pending cleanly.
        drop(rx);
        log.push([sample_del()]);
        assert_eq!(log.offset(), 3);
        assert_eq!(shared.load(Ordering::Acquire), 3);
        log.flush();
        assert!(log.pending.is_empty());

        // Re-subscribing gets the next contiguous offset.
        let mut rx2 = tx.subscribe();
        log.push([sample_del(), sample_del()]);
        log.flush();
        let event2 = rx2.try_recv().unwrap();
        assert_eq!(event2.offset, 4);
        assert_eq!(event2.records.len(), 2);
    }

    #[test]
    fn aof_log_sync_fallback_rolls_back_on_mid_loop_write_failure() {
        let backend = MockBackend {
            fail_truncate: true,
            // Allow only the first record (Checkpoint) of the fallback batch to
            // succeed; fail on the second record so rollback must trigger.
            fail_write_after: Some(1),
            ..MockBackend::default()
        };
        let mut log = AofLog::new(backend, FsyncPolicy::Always, 0);
        log.writer.records.push(sample_del());

        let err = log
            .reset_after_snapshot(
                999,
                &[
                    AofRecord::Del { key: "s1".into() },
                    AofRecord::Del { key: "s2".into() },
                ],
            )
            .unwrap_err();
        assert!(matches!(err, FormatError::Io(_)));
        assert!(log.failing());
        // Mid-loop rollback must leave no partial fallback suffix in records.
        assert_eq!(log.writer.records, vec![sample_del()]);
        assert!(!log.has_pending);
    }

    #[test]
    fn aof_log_anchor_bg_save_syncs_all_and_rolls_back_on_write_error() {
        let mut log = AofLog::new(MockBackend::default(), FsyncPolicy::EverySec, 0);
        let schema = AofRecord::Del {
            key: "schema_marker".into(),
        };
        log.anchor_bg_save(777, std::slice::from_ref(&schema))
            .unwrap();
        assert_eq!(
            log.writer.records,
            vec![AofRecord::Checkpoint { snapshot_id: 777 }, schema.clone()]
        );
        assert_eq!(log.writer.flush_calls, 1);
        assert_eq!(log.writer.sync_all_calls, 1);
        assert!(!log.has_pending);
        assert!(!log.failing());

        // Mid-batch write failure during anchor_bg_save rolls back cleanly.
        log.writer.fail_write_after = Some(log.writer.write_calls + 1);
        let before_len = log.writer.records.len();
        assert!(log
            .anchor_bg_save(888, std::slice::from_ref(&schema))
            .is_err());
        assert_eq!(log.writer.records.len(), before_len);
        assert!(!log.has_pending);
        assert!(log.failing());
    }

    #[test]
    fn aof_log_frame_limit_reached_blocks_appends_until_snapshot_replacement() {
        let backend = MockBackend {
            frame_limit_reached: true,
            ..MockBackend::default()
        };
        let mut log = AofLog::new(backend, FsyncPolicy::EverySec, 0);

        assert!(log.is_frame_limit_reached());
        assert!(log.cannot_append());
        assert!(log.failing());
        assert!(!log.append(&[sample_del()]));
        assert!(log.anchor_bg_save(10, &[]).is_err());

        // Atomic snapshot replacement clears the exhausted frame counter.
        log.reset_after_snapshot(11, &[]).unwrap();
        assert!(!log.is_frame_limit_reached());
        assert!(!log.cannot_append());
        assert!(!log.failing());
        assert!(log.append(&[sample_del()]));
        assert!(log.flush());
    }

    #[test]
    fn from_aof_record_restore_uses_replicate_restore_key() {
        let req = from_aof_record(AofRecord::Restore {
            key: "rk".into(),
            ttl_ms: 500,
            data: Bytes::from_static(b"payload"),
        })
        .expect("Restore should map to ShardRequest");
        assert!(matches!(
            req,
            ShardRequest::ReplicateRestoreKey {
                ref key,
                ttl: Some(ttl),
                ..
            } if key == "rk" && ttl == Duration::from_millis(500)
        ));

        let no_ttl = from_aof_record(AofRecord::Restore {
            key: "rk2".into(),
            ttl_ms: 0,
            data: Bytes::from_static(b"payload"),
        })
        .unwrap();
        assert!(matches!(
            no_ttl,
            ShardRequest::ReplicateRestoreKey {
                ref key,
                ttl: None,
                ..
            } if key == "rk2"
        ));
    }
}
