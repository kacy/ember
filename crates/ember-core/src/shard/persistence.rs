//! Shard snapshot writing, serialization, and startup recovery.

use std::path::Path;
use std::time::Duration;

use ember_persistence::aof::AofRecord;
use ember_persistence::format::FormatError;
use ember_persistence::recovery::{self, RecoveryError, RecoveryResult};
use ember_persistence::snapshot::{self, SnapEntry, SnapValue, SnapshotWriter};
use tracing::{info, warn};

use crate::keyspace::{EvictionPolicy, Keyspace};
use crate::types::Value;

use super::{aof, dispatch, ShardPersistenceConfig, ShardResponse};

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

/// Writes a snapshot to disk, then truncates and re-anchors the AOF when AOF
/// persistence is active.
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
    #[cfg(feature = "protobuf")]
    let schema_records: Vec<AofRecord> = if aof.is_some() {
        match schema_registry {
            Some(registry) => match registry.read() {
                Ok(reg) => reg
                    .iter_schemas()
                    .map(|(name, descriptor)| AofRecord::ProtoRegister {
                        name: name.to_owned(),
                        descriptor: descriptor.clone(),
                    })
                    .collect(),
                Err(_) => {
                    warn!(shard_id, "schema registry lock poisoned during snapshot");
                    return ShardResponse::Err("ERR schema registry lock poisoned".into());
                }
            },
            None => Vec::new(),
        }
    } else {
        Vec::new()
    };
    #[cfg(not(feature = "protobuf"))]
    let schema_records: [AofRecord; 0] = [];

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
}
