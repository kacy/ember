//! AOF record translation, buffered AOF writer state, and replication log batching.

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use ember_persistence::aof::{AofRecord, AofWriter, FsyncPolicy};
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
        AofRecord::Restore { key, ttl_ms, data } => Some(ShardRequest::RestoreKey {
            key,
            ttl_ms,
            data,
            replace: true,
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
    }
}

/// Low-level AOF writer operations, abstracted as a trait so [`AofLog`] can be
/// unit-tested against deterministic fault injection without runtime overhead.
pub(super) trait AofBackend {
    fn needs_rewrite(&self) -> bool;
    fn write_record(&mut self, record: &AofRecord) -> Result<(), FormatError>;
    fn flush(&mut self) -> Result<(), FormatError>;
    fn sync(&mut self) -> Result<(), FormatError>;
    fn truncate(&mut self, snapshot_crc: u32) -> Result<(), FormatError>;
}

impl AofBackend for AofWriter {
    fn needs_rewrite(&self) -> bool {
        AofWriter::needs_rewrite(self)
    }

    fn write_record(&mut self, record: &AofRecord) -> Result<(), FormatError> {
        AofWriter::write_record(self, record)
    }

    fn flush(&mut self) -> Result<(), FormatError> {
        AofWriter::flush(self)
    }

    fn sync(&mut self) -> Result<(), FormatError> {
        AofWriter::sync(self)
    }

    fn truncate(&mut self, snapshot_crc: u32) -> Result<(), FormatError> {
        AofWriter::truncate(self, snapshot_crc)
    }
}

/// Error returned by [`AofLog::reset_after_snapshot`].
#[derive(Debug)]
pub(super) enum SnapshotAofError {
    Truncate(FormatError),
    #[cfg_attr(not(feature = "protobuf"), allow(dead_code))]
    Write(FormatError),
    Sync(FormatError),
}

impl fmt::Display for SnapshotAofError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Truncate(e) => write!(f, "aof truncate failed: {e}"),
            Self::Write(e) => write!(f, "aof write failed: {e}"),
            Self::Sync(e) => write!(f, "aof sync failed: {e}"),
        }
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
/// - A real `flush()` clears `write_errors` only — never `sync_errors`.
/// - Only a successful `sync()` or [`reset_after_snapshot`](Self::reset_after_snapshot)
///   clears `sync_errors`.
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
        }
    }

    /// Whether any write or sync failure is active. Writes are rejected while true.
    pub(super) fn failing(&self) -> bool {
        self.write_errors > 0 || self.sync_errors > 0
    }

    /// Whether the underlying AOF file requires a snapshot rewrite before appending.
    pub(super) fn needs_rewrite(&self) -> bool {
        self.writer.needs_rewrite()
    }

    /// Queues `records`, and under `FsyncPolicy::Always` flushes and fsyncs them
    /// immediately. Returns `true` if durability matches the configured policy.
    pub(super) fn append(&mut self, records: &[AofRecord]) -> bool {
        if records.is_empty() {
            return true;
        }
        for record in records {
            if let Err(e) = self.writer.write_record(record) {
                self.record_write_error(&e);
                return false;
            }
            self.has_pending = true;
        }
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
        !self.failing()
    }

    /// Writes pending buffered records to the OS.
    ///
    /// When nothing is pending, this is a no-op that leaves error state intact
    /// (preventing a read-only burst from clearing a prior sync failure).
    pub(super) fn flush(&mut self) -> bool {
        if !self.has_pending {
            return !self.failing();
        }
        match self.writer.flush() {
            Ok(()) => {
                self.has_pending = false;
                self.clear_write_errors();
                !self.failing()
            }
            Err(e) => {
                // Pending bytes remain buffered in the writer for retry.
                self.record_write_error(&e);
                false
            }
        }
    }

    /// Runs on the periodic fsync tick: fsyncs under `EverySec`, and retries
    /// `sync()` while failing under any policy so the shard can recover.
    pub(super) fn tick(&mut self) {
        if self.policy == FsyncPolicy::EverySec || self.failing() {
            match self.writer.sync() {
                Ok(()) => {
                    self.has_pending = false;
                    self.clear_all_errors();
                }
                Err(e) => self.record_sync_error(&e),
            }
        }
    }

    /// Truncates the AOF to a checkpoint referencing `snapshot_crc`, writes
    /// `post_truncate` records (e.g. protobuf schemas), and fsyncs.
    ///
    /// If truncation fails, appends a fallback checkpoint to the existing AOF
    /// so recovery still skips records already present in the snapshot.
    pub(super) fn reset_after_snapshot(
        &mut self,
        snapshot_crc: u32,
        post_truncate: &[AofRecord],
    ) -> Result<(), SnapshotAofError> {
        if let Err(e) = self.writer.truncate(snapshot_crc) {
            let checkpoint = AofRecord::Checkpoint { snapshot_crc };
            if let Err(cp_err) = self
                .writer
                .write_record(&checkpoint)
                .and_then(|()| self.writer.sync())
            {
                warn!(
                    shard_id = self.shard_id,
                    "aof checkpoint after snapshot failed: {cp_err}"
                );
            }
            self.record_write_error(&e);
            return Err(SnapshotAofError::Truncate(e));
        }

        self.has_pending = false;
        for record in post_truncate {
            if let Err(e) = self.writer.write_record(record) {
                self.record_write_error(&e);
                return Err(SnapshotAofError::Write(e));
            }
            self.has_pending = true;
        }

        if let Err(e) = self.writer.sync() {
            self.record_sync_error(&e);
            return Err(SnapshotAofError::Sync(e));
        }

        self.has_pending = false;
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
}

#[cfg(test)]
mod tests {
    use std::io;

    use super::*;

    #[derive(Default)]
    struct MockBackend {
        fail_write: bool,
        fail_flush: bool,
        fail_sync: bool,
        fail_truncate: bool,
        write_calls: usize,
        flush_calls: usize,
        sync_calls: usize,
        truncate_calls: usize,
        records: Vec<AofRecord>,
    }

    fn io_err() -> FormatError {
        FormatError::Io(io::Error::other("simulated disk failure"))
    }

    impl AofBackend for MockBackend {
        fn needs_rewrite(&self) -> bool {
            false
        }

        fn write_record(&mut self, record: &AofRecord) -> Result<(), FormatError> {
            self.write_calls += 1;
            if self.fail_write {
                return Err(io_err());
            }
            self.records.push(record.clone());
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

        fn truncate(&mut self, _snapshot_crc: u32) -> Result<(), FormatError> {
            self.truncate_calls += 1;
            if self.fail_truncate {
                return Err(io_err());
            }
            self.records.clear();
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
        assert!(from_aof_record(AofRecord::Checkpoint { snapshot_crc: 42 }).is_none());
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
    fn aof_log_vacuous_flush_does_not_clear_sync_failure() {
        let backend = MockBackend {
            fail_sync: true,
            ..MockBackend::default()
        };
        let mut log = AofLog::new(backend, FsyncPolicy::EverySec, 0);

        // Periodic tick fails sync_data().
        log.tick();
        assert!(log.failing());
        assert_eq!(log.writer.flush_calls, 0);

        // A read-only burst calls flush() with nothing pending: must NOT clear failure.
        assert!(!log.flush());
        assert!(log.failing());
        assert_eq!(log.writer.flush_calls, 0);

        // Once disk recovers, the next tick clears the failure.
        log.writer.fail_sync = false;
        log.tick();
        assert!(!log.failing());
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
            fail_flush: true,
            fail_sync: true,
            ..MockBackend::default()
        };
        let mut log = AofLog::new(backend, FsyncPolicy::EverySec, 0);

        log.append(&[sample_del()]);
        assert!(!log.flush());
        log.tick();
        assert_eq!(log.write_errors, 1);
        assert_eq!(log.sync_errors, 1);

        // Flush succeeds, clearing write_errors, but sync_errors remains active.
        log.writer.fail_flush = false;
        assert!(!log.flush());
        assert_eq!(log.write_errors, 0);
        assert_eq!(log.sync_errors, 1);
        assert!(log.failing());

        // Sync recovers on tick.
        log.writer.fail_sync = false;
        log.tick();
        assert!(!log.failing());
    }

    #[test]
    fn aof_log_always_policy_sync_failure_persists_across_read_bursts() {
        let backend = MockBackend {
            fail_sync: true,
            ..MockBackend::default()
        };
        let mut log = AofLog::new(backend, FsyncPolicy::Always, 0);

        // Flush succeeds, sync fails -> sync_errors = 1, has_pending = false.
        assert!(!log.append(&[sample_del()]));
        assert!(log.failing());
        assert_eq!(log.write_errors, 0);
        assert_eq!(log.sync_errors, 1);

        // Read-only flush must not reset sync_errors.
        let flushes_before = log.writer.flush_calls;
        assert!(!log.flush());
        assert_eq!(log.writer.flush_calls, flushes_before);
        assert!(log.failing());

        // Recovery on tick.
        log.writer.fail_sync = false;
        log.tick();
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

        // Snapshot rewrite succeeds once disk is healthy, clearing prior errors.
        log.writer.fail_sync = false;
        log.reset_after_snapshot(123, &[sample_del()]).unwrap();
        assert!(!log.failing());
        assert_eq!(log.writer.truncate_calls, 1);
        assert_eq!(log.writer.records.len(), 1);

        // Truncate failure writes fallback checkpoint and marks log failing.
        log.writer.fail_truncate = true;
        let err = log.reset_after_snapshot(456, &[]).unwrap_err();
        assert!(matches!(err, SnapshotAofError::Truncate(_)));
        assert!(log.failing());
        assert!(matches!(
            log.writer.records.last(),
            Some(AofRecord::Checkpoint { snapshot_crc: 456 })
        ));

        // Post-truncate write failure marks log failing and propagates error.
        log.writer.fail_truncate = false;
        log.writer.fail_write = true;
        let err = log.reset_after_snapshot(789, &[sample_del()]).unwrap_err();
        assert!(matches!(err, SnapshotAofError::Write(_)));
        assert!(log.failing());

        // Post-truncate sync failure marks log failing and propagates error.
        log.writer.fail_write = false;
        log.writer.fail_sync = true;
        let err = log.reset_after_snapshot(999, &[]).unwrap_err();
        assert!(matches!(err, SnapshotAofError::Sync(_)));
        assert!(log.failing());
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
}
