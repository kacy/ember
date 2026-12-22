//! Recovery: loading a shard's snapshot and replaying its AOF on startup.
//!
//! [`recover_shard`] reads the files and hands their contents to a
//! [`Recover`] target. The shard implements it with its keyspace, so a
//! replayed record runs the same code as the write that logged it.
//!
//! 1. The snapshot's entries go to [`Recover::restore`], except those whose
//!    TTL ran out while the server was down.
//! 2. A first pass over the AOF decodes every record without applying any.
//!    It cuts off a record left partial by a crash and finds where replay
//!    starts.
//! 3. A second pass hands the records from that point to [`Recover::apply`].
//!
//! A file that can't be read fails recovery with a [`RecoveryError`]: it is
//! corrupt in the middle, encrypted with a key that wasn't given, or in a
//! format this build doesn't support. The shard must not start then. If it
//! did, its next save would replace the file with the little it recovered.
//!
//! Replay starts after the last checkpoint that names the loaded snapshot:
//! the records before it are already in the snapshot, as when truncating
//! the AOF after a save failed. An AOF that starts with a checkpoint for a
//! different snapshot, and never reaches one for the loaded snapshot, came
//! before it: the server stopped after the snapshot was saved and before
//! the AOF was truncated. Its records are all in the snapshot, so none are
//! replayed, and the caller must rewrite the file.
//!
//! That check needs the leading checkpoint, which a new AOF lacks, so
//! recovery also reports an AOF that doesn't start with one for the caller
//! to rewrite.

use std::path::{Path, PathBuf};
use std::time::Duration;

use tracing::warn;

use crate::aof::{self, AofReader, AofRecord};
use crate::format::{self, FormatError};
use crate::frame::Key;
use crate::snapshot::{self, SnapValue, SnapshotReader};

/// Receives the state that recovery reads back.
pub trait Recover {
    /// Stores a key from the snapshot. `ttl` is the time it has left.
    fn restore(&mut self, key: String, value: SnapValue, ttl: Option<Duration>);

    /// Repeats a write from the AOF.
    fn apply(&mut self, record: AofRecord);
}

/// What [`recover_shard`] found.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct RecoveryResult {
    /// Whether a snapshot was loaded.
    pub loaded_snapshot: bool,
    /// Whether any AOF records were replayed.
    pub replayed_aof: bool,
    /// The AOF was written before the loaded snapshot, so it was skipped.
    /// The caller must rewrite it before appending: otherwise the next
    /// recovery would skip the new writes too.
    pub stale_aof: bool,
    /// There is no AOF, or it doesn't start with a checkpoint, as a new
    /// file doesn't. If a snapshot were saved and the server stopped before
    /// the AOF was truncated, the next recovery couldn't tell the AOF came
    /// before that snapshot and would replay it on top. The caller should
    /// rewrite the AOF before appending to it, which starts it with one.
    pub unanchored_aof: bool,
}

/// A file recovery couldn't read. Nothing was changed on disk.
#[derive(Debug, thiserror::Error)]
pub enum RecoveryError {
    /// Failed to open, decode, or verify the shard's snapshot file.
    #[error("failed to load snapshot {}: {source}", path.display())]
    Snapshot { path: PathBuf, source: FormatError },
    /// Failed to open, scan, or replay the shard's AOF file.
    #[error("failed to read aof {}: {source}", path.display())]
    Aof { path: PathBuf, source: FormatError },
    /// An offline key rotation was interrupted mid-swap and must be resumed
    /// before starting the server.
    #[error(
        "interrupted key rotation detected (found {}); re-run `ember-server --rotate-key` to complete the rotation before starting the server",
        path.display()
    )]
    InterruptedKeyRotation { path: PathBuf },
}

/// Recovers a shard's state from its snapshot and AOF into `target`.
pub fn recover_shard(
    data_dir: &Path,
    shard_id: u16,
    target: &mut impl Recover,
) -> Result<RecoveryResult, RecoveryError> {
    recover_shard_impl(data_dir, shard_id, None, target)
}

/// Like [`recover_shard`], for files encrypted with `key`. Plaintext files
/// are refused.
#[cfg(feature = "encryption")]
pub fn recover_shard_encrypted(
    data_dir: &Path,
    shard_id: u16,
    key: &crate::encryption::EncryptionKey,
    target: &mut impl Recover,
) -> Result<RecoveryResult, RecoveryError> {
    recover_shard_impl(data_dir, shard_id, Some(key), target)
}

fn recover_shard_impl(
    data_dir: &Path,
    shard_id: u16,
    key: Option<&Key>,
    target: &mut impl Recover,
) -> Result<RecoveryResult, RecoveryError> {
    match format::pending_rotation_journal(data_dir) {
        Ok(Some(path)) => return Err(RecoveryError::InterruptedKeyRotation { path }),
        Ok(None) => {}
        Err(e) => {
            return Err(RecoveryError::Snapshot {
                path: data_dir.join(format::ROTATE_JOURNAL_FILE),
                source: FormatError::Io(e),
            });
        }
    }

    let mut result = RecoveryResult::default();

    let snap_path = snapshot::snapshot_path(data_dir, shard_id);
    let aof_path = aof::aof_path(data_dir, shard_id);
    // Load expired snapshot entries provisionally when a non-empty AOF is present;
    // once `scan_aof` determines whether non-stale post-snapshot records will
    // replay, expired entries are either handed to `target` with `Duration::ZERO`
    // (so `hold_expiry()` keeps them alive for post-snapshot PERSIST/EXPIRE/RENAME)
    // or filtered out before restoring.
    let maybe_has_aof = std::fs::metadata(&aof_path).is_ok_and(|m| m.len() > 0);
    let mut loaded_entries = None;
    let mut snapshot_id = None;
    match std::fs::metadata(&snap_path) {
        Ok(_) => {
            let (entries, id) =
                load_snapshot(&snap_path, shard_id, key, maybe_has_aof).map_err(|source| {
                    RecoveryError::Snapshot {
                        path: snap_path.clone(),
                        source,
                    }
                })?;
            loaded_entries = Some(entries);
            result.loaded_snapshot = true;
            snapshot_id = Some(id);
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => {
            return Err(RecoveryError::Snapshot {
                path: snap_path,
                source: FormatError::Io(e),
            });
        }
    }

    // An empty or zero-filled initial header AOF is one whose header never
    // reached disk, as a power loss right after creating it leaves; the writer
    // starts it over. Real I/O errors (e.g. permission denied) must fail
    // recovery rather than look empty.
    let aof_error = |source| RecoveryError::Aof {
        path: aof_path.clone(),
        source,
    };
    let max_init_header_len = if key.is_some() {
        crate::frame::MAX_AOF_HEADER_LEN as u64
    } else {
        crate::frame::HEADER_LEN as u64
    };
    let restore_entries =
        |entries: Option<Vec<LoadedEntry>>,
         keep_expired: bool,
         target: &mut dyn FnMut(String, SnapValue, Option<Duration>)| {
            if let Some(entries) = entries {
                for (k, v, ttl) in entries {
                    if keep_expired || ttl != Some(Duration::ZERO) {
                        target(k, v, ttl);
                    }
                }
            }
        };
    match std::fs::metadata(&aof_path) {
        Ok(m) if m.len() == 0 => {
            restore_entries(loaded_entries, false, &mut |k, v, ttl| {
                target.restore(k, v, ttl);
            });
            result.unanchored_aof = true;
            return Ok(result);
        }
        Ok(m) if m.len() <= max_init_header_len => {
            let bytes = std::fs::read(&aof_path).map_err(|e| aof_error(FormatError::Io(e)))?;
            if bytes.iter().all(|&b| b == 0) {
                warn!(
                    shard_id,
                    len = bytes.len(),
                    "aof contains only zeroed initial header bytes; treating as empty"
                );
                restore_entries(loaded_entries, false, &mut |k, v, ttl| {
                    target.restore(k, v, ttl);
                });
                result.unanchored_aof = true;
                return Ok(result);
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            restore_entries(loaded_entries, false, &mut |k, v, ttl| {
                target.restore(k, v, ttl);
            });
            result.unanchored_aof = true;
            return Ok(result);
        }
        Err(e) => return Err(aof_error(FormatError::Io(e))),
        Ok(_) => {}
    }
    let scan = scan_aof(&aof_path, shard_id, snapshot_id, key).map_err(aof_error)?;
    if scan.stale {
        warn!(
            shard_id,
            "aof was written before the snapshot; skipping its records"
        );
        result.stale_aof = true;
    }
    result.unanchored_aof = !scan.anchored;
    restore_entries(
        loaded_entries,
        scan.has_post_snapshot_records,
        &mut |k, v, ttl| target.restore(k, v, ttl),
    );
    let count = replay_aof(&aof_path, shard_id, scan.start, key, target).map_err(aof_error)?;
    result.replayed_aof = count > 0;
    Ok(result)
}

/// A snapshot entry as (key, value, TTL left).
type LoadedEntry = (String, SnapValue, Option<Duration>);

/// Loads entries from a snapshot file.
///
/// When `keep_expired` is `false`, entries whose TTL ran out since the
/// snapshot was written are skipped. When `keep_expired` is `true`, expired
/// entries are loaded with `Some(Duration::ZERO)` so the caller can hold
/// expiry across post-snapshot AOF replay (`PERSIST`/`EXPIRE`/`RENAME`) and
/// purge any keys still expired afterwards. Also returns the snapshot's 64-bit
/// ID, which the AOF's checkpoint record refers to.
fn load_snapshot(
    path: &Path,
    expected_shard_id: u16,
    key: Option<&Key>,
    keep_expired: bool,
) -> Result<(Vec<LoadedEntry>, u64), FormatError> {
    let mut reader = SnapshotReader::open_with(path, key)?;

    if reader.shard_id != expected_shard_id {
        return Err(FormatError::InvalidData(format!(
            "snapshot shard_id {} does not match expected {}",
            reader.shard_id, expected_shard_id
        )));
    }

    let mut entries = Vec::new();
    while let Some(entry) = reader.read_entry()? {
        let ttl = match entry.expires_at_ms {
            0 => None,
            at => match aof::ms_until(at) {
                Some(ms) => Some(Duration::from_millis(ms)),
                None if keep_expired => Some(Duration::ZERO),
                None => continue, // expired since the snapshot was written
            },
        };
        entries.push((entry.key, entry.value, ttl));
    }

    let id = reader.verify_footer()?;
    Ok((entries, id))
}

/// Where replay of an AOF starts, as found by [`scan_aof`].
struct AofScan {
    /// Index of the first record to replay. Past the end for a stale AOF.
    start: usize,
    /// The AOF came before the loaded snapshot.
    stale: bool,
    /// The AOF starts with a checkpoint.
    anchored: bool,
    /// At least one non-checkpoint record at or after `start` will be replayed.
    has_post_snapshot_records: bool,
}

/// The first pass over the AOF: decodes every record without applying any,
/// finds where replay starts, and cuts off a partial record at the end.
fn scan_aof(
    path: &Path,
    shard_id: u16,
    snapshot_id: Option<u64>,
    key: Option<&Key>,
) -> Result<AofScan, FormatError> {
    let mut reader = AofReader::open_with(path, key, Some(shard_id))?;
    let (mut index, mut start, mut stale, mut anchored) = (0, 0, false, false);
    let mut last_non_checkpoint = None;
    while let Some(record) = reader.read_record()? {
        if let AofRecord::Checkpoint { snapshot_id: id } = record {
            anchored |= index == 0;
            match snapshot_id {
                Some(loaded) if loaded == id => {
                    start = index + 1;
                    stale = false;
                }
                Some(_) if index == 0 => stale = true,
                _ => {}
            }
        } else {
            last_non_checkpoint = Some(index);
        }
        index += 1;
    }
    truncate_torn_tail(path, reader.valid_len())?;
    let has_post_snapshot_records = !stale && last_non_checkpoint.is_some_and(|i| i >= start);
    if stale {
        start = usize::MAX;
    }
    Ok(AofScan {
        start,
        stale,
        anchored,
        has_post_snapshot_records,
    })
}

/// The second pass: hands the records from index `start` on to `target`.
/// Returns how many it applied.
fn replay_aof(
    path: &Path,
    shard_id: u16,
    start: usize,
    key: Option<&Key>,
    target: &mut impl Recover,
) -> Result<usize, FormatError> {
    let mut reader = AofReader::open_with(path, key, Some(shard_id))?;
    let mut count = 0;
    let mut index = 0;
    while let Some(record) = reader.read_record()? {
        if (index >= start || always_replayed(&record))
            && !matches!(record, AofRecord::Checkpoint { .. })
        {
            target.apply(record);
            count += 1;
        }
        index += 1;
    }
    Ok(count)
}

/// Records replayed even before the replay start. Schemas live only in the
/// AOF, never in the snapshot, and registering one again is harmless.
fn always_replayed(record: &AofRecord) -> bool {
    #[cfg(feature = "protobuf")]
    {
        matches!(record, AofRecord::ProtoRegister { .. })
    }
    #[cfg(not(feature = "protobuf"))]
    {
        let _ = record;
        false
    }
}

/// Cuts off a partial record left at the end of the AOF by a crash.
///
/// The writer appends at end of file. If the partial bytes stayed, the next
/// records would land after them, and the following recovery would misread
/// those records as part of the partial one.
fn truncate_torn_tail(path: &Path, valid_len: u64) -> Result<(), FormatError> {
    let file = std::fs::OpenOptions::new().write(true).open(path)?;
    let file_len = file.metadata()?.len();
    if file_len > valid_len {
        warn!(
            path = %path.display(),
            dropped_bytes = file_len - valid_len,
            "aof ends with a partial record, truncating it"
        );
        file.set_len(valid_len)?;
        file.sync_all()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aof::AofWriter;
    use crate::snapshot::{SnapEntry, SnapshotWriter};
    use bytes::Bytes;

    /// A recovery target that records what it is given.
    #[derive(Default)]
    struct Recorded {
        restored: Vec<(String, Option<Duration>)>,
        applied: Vec<AofRecord>,
    }

    impl Recover for Recorded {
        fn restore(&mut self, key: String, _value: SnapValue, ttl: Option<Duration>) {
            self.restored.push((key, ttl));
        }

        fn apply(&mut self, record: AofRecord) {
            self.applied.push(record);
        }
    }

    fn recover(dir: &Path) -> (Recorded, RecoveryResult) {
        let mut target = Recorded::default();
        let result = recover_shard(dir, 0, &mut target).expect("recovery");
        (target, result)
    }

    #[test]
    fn an_empty_aof_is_treated_as_missing() {
        let dir = temp_dir();
        std::fs::write(aof::aof_path(dir.path(), 0), b"").unwrap();
        let (target, result) = recover(dir.path());
        assert!(target.applied.is_empty());
        assert!(result.unanchored_aof);
    }

    #[cfg(unix)]
    #[test]
    fn aof_metadata_io_error_is_propagated_not_treated_as_empty() {
        let dir = temp_dir();
        let aof_path = aof::aof_path(dir.path(), 0);
        // Self-referential symlink causes metadata() to fail with ELOOP, not NotFound.
        std::os::unix::fs::symlink(&aof_path, &aof_path).unwrap();

        let mut target = Recorded::default();
        let err = recover_shard(dir.path(), 0, &mut target).unwrap_err();
        assert!(matches!(err, RecoveryError::Aof { .. }), "{err}");
    }

    fn temp_dir() -> tempfile::TempDir {
        tempfile::tempdir().expect("create temp dir")
    }

    /// Appends `records` to shard 0's AOF in `dir`, returning the offset
    /// where each record ends.
    fn write_aof(dir: &Path, records: &[AofRecord]) -> Vec<u64> {
        let path = aof::aof_path(dir, 0);
        let mut writer = AofWriter::open(&path).unwrap();
        records
            .iter()
            .map(|record| {
                writer.write_record(record).unwrap();
                writer.sync().unwrap();
                std::fs::metadata(&path).unwrap().len()
            })
            .collect()
    }

    /// Writes a snapshot of shard 0 holding `keys`, each with the unix ms
    /// time it expires at (0 for never), and returns its random 64-bit ID.
    fn write_snapshot(dir: &Path, keys: &[(&str, u64)]) -> u64 {
        let mut writer = SnapshotWriter::create(snapshot::snapshot_path(dir, 0), 0).unwrap();
        for &(key, expires_at_ms) in keys {
            writer
                .write_entry(&SnapEntry {
                    key: key.into(),
                    value: SnapValue::String(Bytes::from("v")),
                    expires_at_ms,
                })
                .unwrap();
        }
        writer.finish().unwrap()
    }

    fn del(key: &str) -> AofRecord {
        AofRecord::Del { key: key.into() }
    }

    fn checkpoint(snapshot_id: u64) -> AofRecord {
        AofRecord::Checkpoint { snapshot_id }
    }

    #[test]
    fn empty_dir_recovers_nothing() {
        let dir = temp_dir();
        let (target, result) = recover(dir.path());
        let expected = RecoveryResult {
            unanchored_aof: true,
            ..RecoveryResult::default()
        };
        assert_eq!(result, expected);
        assert!(target.restored.is_empty() && target.applied.is_empty());
    }

    #[test]
    fn an_aof_is_anchored_only_when_it_starts_with_a_checkpoint() {
        let dir = temp_dir();
        write_aof(dir.path(), &[del("a"), checkpoint(1)]);
        assert!(recover(dir.path()).1.unanchored_aof);

        let dir = temp_dir();
        write_aof(dir.path(), &[checkpoint(1), del("a")]);
        assert!(!recover(dir.path()).1.unanchored_aof);
    }

    #[test]
    fn snapshot_then_aof() {
        let dir = temp_dir();
        write_snapshot(dir.path(), &[("a", 0), ("b", aof::unix_now_ms() + 60_000)]);
        write_aof(dir.path(), &[del("a")]);

        let (target, result) = recover(dir.path());
        assert!(result.loaded_snapshot && result.replayed_aof);
        assert_eq!(target.restored.len(), 2);
        assert!(target
            .restored
            .iter()
            .any(|(k, ttl)| k == "b" && ttl.is_some()));
        assert_eq!(target.applied, [del("a")]);
    }

    #[test]
    fn keys_that_expired_since_the_snapshot_are_left_out() {
        // the expiry is a point in time, so a snapshot restored from a
        // backup, whatever its file time, can't bring back expired keys
        let dir = temp_dir();
        let now = aof::unix_now_ms();
        write_snapshot(
            dir.path(),
            &[
                ("gone", now - 1_000),
                ("forever", 0),
                ("later", now + 60_000),
            ],
        );

        let (target, _) = recover(dir.path());
        let keys: Vec<_> = target.restored.iter().map(|(k, _)| k.as_str()).collect();
        assert_eq!(keys, ["forever", "later"]);
        let later_ttl = target.restored[1].1.unwrap();
        assert!(later_ttl > Duration::from_secs(50) && later_ttl <= Duration::from_secs(60));
    }

    #[test]
    fn corrupt_snapshot_fails_recovery() {
        let dir = temp_dir();
        std::fs::write(snapshot::snapshot_path(dir.path(), 0), b"garbage").unwrap();
        write_aof(dir.path(), &[del("a")]);

        let mut target = Recorded::default();
        let err = recover_shard(dir.path(), 0, &mut target).unwrap_err();
        assert!(matches!(err, RecoveryError::Snapshot { .. }), "{err}");
        assert!(target.applied.is_empty());
    }

    #[test]
    fn aof_corrupt_mid_file_fails_recovery_and_applies_nothing() {
        // applying the good records before the damage could leave a
        // prefix that doesn't match any state the server was in
        let dir = temp_dir();
        let ends = write_aof(dir.path(), &[del("a"), del("b"), del("c")]);
        let path = aof::aof_path(dir.path(), 0);
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[ends[1] as usize - 1] ^= 0xFF; // the second record's CRC
        std::fs::write(&path, &bytes).unwrap();

        let mut target = Recorded::default();
        let err = recover_shard(dir.path(), 0, &mut target).unwrap_err();
        assert!(matches!(err, RecoveryError::Aof { .. }), "{err}");
        assert!(target.applied.is_empty());
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
    }

    #[cfg(feature = "encryption")]
    #[test]
    fn encrypted_aof_fails_recovery_without_its_key() {
        use crate::encryption::EncryptionKey;

        let dir = temp_dir();
        let path = aof::aof_path(dir.path(), 0);
        let mut writer =
            AofWriter::open_encrypted(&path, EncryptionKey::from_bytes([0x42; 32])).unwrap();
        writer.write_record(&del("a")).unwrap();
        writer.sync().unwrap();
        drop(writer);

        let mut target = Recorded::default();
        let err = recover_shard(dir.path(), 0, &mut target).unwrap_err();
        assert!(matches!(err, RecoveryError::Aof { .. }), "{err}");

        let wrong = EncryptionKey::from_bytes([0xFF; 32]);
        let err = recover_shard_encrypted(dir.path(), 0, &wrong, &mut target).unwrap_err();
        assert!(matches!(err, RecoveryError::Aof { .. }), "{err}");
        assert!(target.applied.is_empty());
    }

    #[test]
    fn writes_after_a_torn_tail_survive_the_next_restart() {
        use std::io::Write;

        let dir = temp_dir();
        write_aof(dir.path(), &[del("a")]);
        // a crash halfway through writing the next record
        let mut partial = del("b").to_bytes().unwrap();
        partial.truncate(partial.len() / 2);
        std::fs::OpenOptions::new()
            .append(true)
            .open(aof::aof_path(dir.path(), 0))
            .unwrap()
            .write_all(&partial)
            .unwrap();

        assert_eq!(recover(dir.path()).0.applied, [del("a")]);
        write_aof(dir.path(), &[del("c")]);
        assert_eq!(recover(dir.path()).0.applied, [del("a"), del("c")]);
    }

    #[test]
    fn a_zeroed_tail_is_cut_off() {
        // some filesystems leave zeros where a crash cut off a write
        use std::io::Write;

        let dir = temp_dir();
        write_aof(dir.path(), &[del("a")]);
        std::fs::OpenOptions::new()
            .append(true)
            .open(aof::aof_path(dir.path(), 0))
            .unwrap()
            .write_all(&[0; 64])
            .unwrap();

        assert_eq!(recover(dir.path()).0.applied, [del("a")]);
        write_aof(dir.path(), &[del("b")]);
        assert_eq!(recover(dir.path()).0.applied, [del("a"), del("b")]);
    }

    #[test]
    fn a_damaged_length_mid_file_fails_recovery() {
        // a length claiming more than the file holds looks like a torn
        // tail. its check copy tells it apart, so the records after it
        // aren't cut off
        let dir = temp_dir();
        let ends = write_aof(dir.path(), &[del("a"), del("b"), del("c")]);
        let path = aof::aof_path(dir.path(), 0);
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[ends[0] as usize + 3] = 0x7f; // the second record's length
        std::fs::write(&path, &bytes).unwrap();

        let mut target = Recorded::default();
        let err = recover_shard(dir.path(), 0, &mut target).unwrap_err();
        assert!(matches!(err, RecoveryError::Aof { .. }), "{err}");
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
    }

    #[test]
    fn aof_after_its_snapshot_is_replayed() {
        let dir = temp_dir();
        let crc = write_snapshot(dir.path(), &[]);
        write_aof(dir.path(), &[checkpoint(crc), del("a")]);

        let (target, result) = recover(dir.path());
        assert_eq!(target.applied, [del("a")]);
        assert!(!result.stale_aof);
    }

    #[test]
    fn aof_from_before_the_snapshot_is_skipped() {
        // the snapshot was saved, then the server stopped before the AOF
        // was truncated; its records are already in the snapshot
        let dir = temp_dir();
        let crc = write_snapshot(dir.path(), &[]);
        write_aof(dir.path(), &[checkpoint(crc ^ 1), del("a")]);

        let (target, result) = recover(dir.path());
        assert!(target.applied.is_empty());
        assert!(result.stale_aof);
    }

    #[test]
    fn replay_starts_after_the_checkpoint_for_the_snapshot() {
        // truncating failed after the snapshot, so a checkpoint was
        // appended to the old AOF instead
        let dir = temp_dir();
        let crc = write_snapshot(dir.path(), &[]);
        write_aof(
            dir.path(),
            &[checkpoint(crc ^ 1), del("a"), checkpoint(crc), del("b")],
        );

        let (target, result) = recover(dir.path());
        assert_eq!(target.applied, [del("b")]);
        assert!(!result.stale_aof);
    }

    #[cfg(feature = "protobuf")]
    #[test]
    fn schemas_are_replayed_from_a_stale_aof() {
        let dir = temp_dir();
        let id = write_snapshot(dir.path(), &[]);
        let register = AofRecord::ProtoRegister {
            name: "s".into(),
            descriptor: Bytes::from("d"),
        };
        write_aof(
            dir.path(),
            &[checkpoint(id ^ 1), register.clone(), del("a")],
        );

        let (target, result) = recover(dir.path());
        assert!(result.stale_aof);
        assert_eq!(target.applied, [register]);
    }

    #[test]
    fn crash_between_empty_snapshot_and_aof_truncate_does_not_resurrect_keys() {
        // Two empty snapshots must get distinct random non-zero IDs so a
        // crash after FLUSHALL + empty BGSAVE (before AOF truncate) marks the
        // old AOF stale instead of replaying its writes over the empty snapshot.
        let dir = temp_dir();
        let first_empty_id = write_snapshot(dir.path(), &[]);
        write_aof(
            dir.path(),
            &[
                checkpoint(first_empty_id),
                AofRecord::Set {
                    key: "ghost".into(),
                    value: Bytes::from("resurrected"),
                    expire_ms: -1,
                },
                AofRecord::FlushAll,
            ],
        );
        // Save a new empty snapshot and simulate crashing before AOF truncate.
        let second_empty_id = write_snapshot(dir.path(), &[]);
        assert_ne!(first_empty_id, 0);
        assert_ne!(second_empty_id, 0);
        assert_ne!(first_empty_id, second_empty_id);

        let (target, result) = recover(dir.path());
        assert!(result.loaded_snapshot);
        assert!(result.stale_aof);
        assert!(target.restored.is_empty());
        assert!(target.applied.is_empty());
    }

    #[cfg(feature = "encryption")]
    #[test]
    fn copied_shard_bound_encrypted_aof_is_refused_on_another_shard() {
        use crate::encryption::EncryptionKey;

        let dir = temp_dir();
        let key = EncryptionKey::from_bytes([0x5A; 32]);
        let shard0_path = aof::aof_path(dir.path(), 0);
        {
            let mut writer =
                AofWriter::open_encrypted_for_shard(&shard0_path, key.clone(), 0).unwrap();
            writer.write_record(&del("secret")).unwrap();
            writer.sync().unwrap();
        }

        // Copying shard-0.aof verbatim to shard-1.aof must be rejected immediately.
        let shard1_path = aof::aof_path(dir.path(), 1);
        std::fs::copy(&shard0_path, &shard1_path).unwrap();
        let mut target = Recorded::default();
        let err = recover_shard_encrypted(dir.path(), 1, &key, &mut target).unwrap_err();
        assert!(
            matches!(
                err,
                RecoveryError::Aof {
                    source: FormatError::InvalidData(_),
                    ..
                }
            ),
            "expected InvalidData on cross-shard copy, got {err:?}"
        );
        assert!(target.applied.is_empty());

        // Even tampering the header's shard_id from 0 to 1 must fail AEAD decryption.
        let mut tampered = std::fs::read(&shard1_path).unwrap();
        tampered[6..8].copy_from_slice(&1u16.to_le_bytes());
        std::fs::write(&shard1_path, &tampered).unwrap();
        let err = recover_shard_encrypted(dir.path(), 1, &key, &mut target).unwrap_err();
        assert!(
            matches!(
                err,
                RecoveryError::Aof {
                    source: FormatError::DecryptionFailed,
                    ..
                }
            ),
            "expected DecryptionFailed on tampered shard_id, got {err:?}"
        );
        assert!(target.applied.is_empty());

        // Recovering shard 0 with its own file succeeds.
        let result = recover_shard_encrypted(dir.path(), 0, &key, &mut target).unwrap();
        assert!(result.replayed_aof);
        assert_eq!(target.applied, [del("secret")]);
    }

    #[test]
    fn zeroed_initial_aof_header_recovers_as_empty_but_large_zero_file_fails() {
        let dir = temp_dir();
        let path = aof::aof_path(dir.path(), 0);

        // <= HEADER_LEN zero bytes looks like an uninitialized header after crash.
        std::fs::write(&path, [0u8; 6]).unwrap();
        let (target, result) = recover(dir.path());
        assert!(target.applied.is_empty());
        assert!(result.unanchored_aof);

        // Larger all-zero file must still fail recovery instead of wiping data.
        std::fs::write(&path, [0u8; 64]).unwrap();
        let mut target = Recorded::default();
        let err = recover_shard(dir.path(), 0, &mut target).unwrap_err();
        assert!(matches!(err, RecoveryError::Aof { .. }), "{err}");

        #[cfg(feature = "encryption")]
        {
            use crate::encryption::EncryptionKey;
            let key = EncryptionKey::from_bytes([0x33; 32]);
            // <= SHARD_BOUND_ENCRYPTED_HEADER_LEN (24B) zero bytes recovers as empty.
            std::fs::write(&path, [0u8; 24]).unwrap();
            let mut target = Recorded::default();
            let res = recover_shard_encrypted(dir.path(), 0, &key, &mut target).unwrap();
            assert!(res.unanchored_aof);
            assert!(target.applied.is_empty());

            // > 24B zero bytes fails encrypted recovery.
            std::fs::write(&path, [0u8; 64]).unwrap();
            let err = recover_shard_encrypted(dir.path(), 0, &key, &mut target).unwrap_err();
            assert!(matches!(err, RecoveryError::Aof { .. }), "{err}");
        }
    }

    #[test]
    fn block_straddling_zeroed_tail_in_aof_recovers_and_truncates() {
        let dir = temp_dir();
        let large = AofRecord::Set {
            key: "big".into(),
            value: Bytes::from(vec![b'z'; 5000]),
            expire_ms: -1,
        };
        let ends = write_aof(dir.path(), &[del("a"), large]);
        let path = aof::aof_path(dir.path(), 0);
        let mut bytes = std::fs::read(&path).unwrap();
        // Zero out the tail starting 4096 bytes into the second record + extra zero block.
        let zero_from = ends[0] as usize + 4096;
        bytes[zero_from..].fill(0);
        bytes.extend_from_slice(&[0u8; 512]);
        std::fs::write(&path, &bytes).unwrap();

        assert_eq!(recover(dir.path()).0.applied, [del("a")]);
        assert_eq!(std::fs::metadata(&path).unwrap().len(), ends[0]);
        write_aof(dir.path(), &[del("b")]);
        assert_eq!(recover(dir.path()).0.applied, [del("a"), del("b")]);
    }

    #[test]
    fn aborted_bgsave_checkpoint_in_live_aof_is_treated_as_noop() {
        // S_old is on disk; BGSAVE wrote Checkpoint(S_new) into the live AOF at T0
        // and then aborted before renaming .snap.tmp -> .snap. All writes before
        // and after Checkpoint(S_new) must still replay cleanly.
        let dir = temp_dir();
        let s_old = write_snapshot(dir.path(), &[("base", 0)]);
        let s_aborted = s_old ^ 0xDEAD_BEEF;
        write_aof(
            dir.path(),
            &[
                checkpoint(s_old),
                del("pre_t0"),
                checkpoint(s_aborted),
                del("post_t0"),
            ],
        );

        let (target, result) = recover(dir.path());
        assert!(result.loaded_snapshot);
        assert!(result.replayed_aof);
        assert!(!result.stale_aof);
        assert!(!result.unanchored_aof);
        assert_eq!(target.applied, [del("pre_t0"), del("post_t0")]);
    }

    #[test]
    fn leftover_rotation_commit_journal_blocks_recovery_with_clear_error() {
        let dir = temp_dir();
        write_snapshot(dir.path(), &[("a", 0)]);
        let journal = dir.path().join(crate::format::ROTATE_JOURNAL_FILE);
        std::fs::write(&journal, b"EMBER-ROTATE-JOURNAL-V1\n").unwrap();

        let mut target = Recorded::default();
        let err = recover_shard(dir.path(), 0, &mut target).unwrap_err();
        assert!(
            matches!(err, RecoveryError::InterruptedKeyRotation { ref path } if path == &journal),
            "expected InterruptedKeyRotation, got {err:?}"
        );
        assert!(
            err.to_string().contains("--rotate-key"),
            "error should instruct operator to re-run --rotate-key: {err}"
        );
        assert!(target.restored.is_empty());
        assert!(target.applied.is_empty());
    }

    #[test]
    fn expired_snapshot_entries_are_kept_with_zero_ttl_only_when_post_snapshot_aof_replays() {
        let now = aof::unix_now_ms();

        // 1. Non-stale AOF with post-snapshot record keeps expired snapshot entry with ZERO ttl.
        let dir = temp_dir();
        let snap_id = write_snapshot(dir.path(), &[("expired", now - 1_000), ("live", 0)]);
        write_aof(
            dir.path(),
            &[
                checkpoint(snap_id),
                AofRecord::Persist {
                    key: "expired".into(),
                },
            ],
        );
        let (target, result) = recover(dir.path());
        assert!(result.loaded_snapshot && result.replayed_aof && !result.stale_aof);
        assert_eq!(
            target.restored,
            [
                ("expired".into(), Some(Duration::ZERO)),
                ("live".into(), None),
            ]
        );
        assert_eq!(
            target.applied,
            [AofRecord::Persist {
                key: "expired".into()
            }]
        );

        // 2. Stale AOF skips expired snapshot entries.
        let dir_stale = temp_dir();
        let snap_id2 = write_snapshot(dir_stale.path(), &[("expired", now - 1_000), ("live", 0)]);
        write_aof(dir_stale.path(), &[checkpoint(snap_id2 ^ 1), del("other")]);
        let (target_stale, result_stale) = recover(dir_stale.path());
        assert!(result_stale.stale_aof);
        assert_eq!(target_stale.restored, [("live".into(), None)]);

        // 3. Anchored AOF with ONLY a checkpoint (no post-snapshot mutations) skips expired entries.
        let dir_cp_only = temp_dir();
        let snap_id3 = write_snapshot(dir_cp_only.path(), &[("expired", now - 1_000), ("live", 0)]);
        write_aof(dir_cp_only.path(), &[checkpoint(snap_id3)]);
        let (target_cp, result_cp) = recover(dir_cp_only.path());
        assert!(!result_cp.stale_aof && !result_cp.replayed_aof);
        assert_eq!(target_cp.restored, [("live".into(), None)]);
    }
}
