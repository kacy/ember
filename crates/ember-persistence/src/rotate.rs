//! Offline encryption key rotation for persistence data directories.
//!
//! Rotates all encrypted snapshot (`shard-{id}.snap`) and AOF (`shard-{id}.aof`)
//! files in a data directory from an old master key to a new master key using a
//! crash-safe, resumable two-phase protocol:
//!
//! 1. **Stage & verify:** Every file is decrypted and fully validated under
//!    `old_key`, re-encrypted with a fresh random salt under `new_key` into a
//!    sibling `*.rotate.tmp` file (preserving each snapshot's `snapshot_id` and
//!    upgrading legacy v6 encrypted AOFs to v7 shard-bound AOFs), fsynced, and
//!    read back end-to-end under `new_key` to confirm decryptability and
//!    entry/record count parity. Once every staged file is verified, a
//!    CRC-protected commit journal (`.rotate-commit.journal`) listing all swaps
//!    is atomically written and fsynced alongside `data_dir`. Any failure
//!    before the commit journal is durable deletes all staged `*.rotate.tmp`
//!    files and leaves the live files untouched.
//! 2. **Atomic swap (resumable):** [`StageGuard`] is disarmed once the commit
//!    journal is durable so a mid-swap failure never deletes remaining verified
//!    `*.rotate.tmp` files. Every staged file is atomically renamed over its
//!    live target, `data_dir` is fsynced, the commit journal is removed, and
//!    `data_dir` is fsynced again. If a crash or I/O error interrupts Phase 2,
//!    normal server startup refuses to open `data_dir` while the commit journal
//!    is present, and re-running [`rotate_data_dir`] validates the journal and
//!    idempotently finishes all remaining swaps.

use std::collections::{BTreeSet, HashSet};
use std::fs::{self, File};
use std::io::{self, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};

use tracing::warn;
use zeroize::Zeroizing;

use crate::aof::AofRecord;
use crate::encryption::EncryptionKey;
use crate::format::{self, FormatError};
use crate::frame::{self, Frame};
use crate::manifest::MANIFEST_FILE;
use crate::snapshot::{self, SnapshotReader};

pub use crate::format::ROTATE_JOURNAL_FILE;

/// Suffix appended to staged temporary files during Phase 1.
const ROTATE_TMP_SUFFIX: &str = ".rotate.tmp";

/// Sibling temporary file used to atomically write [`ROTATE_JOURNAL_FILE`].
const ROTATE_JOURNAL_TMP_FILE: &str = ".rotate-commit.journal.tmp";

/// Header line identifying version 1 of the offline key-rotation commit journal.
const JOURNAL_MAGIC: &str = "EMBER-ROTATE-JOURNAL-V1";

/// Maximum accepted commit journal size in bytes (16 MiB).
const MAX_JOURNAL_BYTES: u64 = 16 * 1024 * 1024;

/// Summary of a completed key rotation.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct RotationReport {
    /// Number of snapshot files (`shard-*.snap`) rotated.
    pub snapshots_rotated: usize,
    /// Number of AOF files (`shard-*.aof`) rotated.
    pub aofs_rotated: usize,
    /// Total snapshot entries re-encrypted and verified across all shards.
    pub entries_rotated: u64,
    /// Total AOF records re-encrypted and verified across all shards.
    pub records_rotated: u64,
}

/// Errors returned by [`rotate_data_dir`].
#[derive(Debug, thiserror::Error)]
pub enum RotationError {
    /// Old and new encryption keys are identical.
    #[error("new encryption key is identical to the current encryption key")]
    SameKey,

    /// The data directory does not exist, is not a directory, or cannot be read.
    #[error("cannot access data directory {}: {source}", path.display())]
    DataDir {
        path: PathBuf,
        #[source]
        source: io::Error,
    },

    /// A shard filename in the data directory is malformed or not a regular file.
    #[error("invalid persistence filename {}: {reason}", path.display())]
    InvalidFileName { path: PathBuf, reason: String },

    /// The shard-count manifest is invalid or inconsistent with the shard files
    /// present in the data directory.
    #[error("shard manifest check failed for {}: {reason}", path.display())]
    Manifest { path: PathBuf, reason: String },

    /// An unencrypted persistence file was found in the data directory.
    #[error(
        "refusing to rotate plaintext file {} (all files must already be encrypted)",
        path.display()
    )]
    PlaintextFile { path: PathBuf },

    /// Failed to read, decrypt, re-encrypt, or verify a snapshot file.
    #[error("failed to rotate snapshot {}: {source}", path.display())]
    Snapshot {
        path: PathBuf,
        #[source]
        source: FormatError,
    },

    /// Failed to read, decrypt, re-encrypt, or verify an AOF file.
    #[error("failed to rotate aof {}: {source}", path.display())]
    Aof {
        path: PathBuf,
        #[source]
        source: FormatError,
    },

    /// Read-back verification of a staged file did not match expected counts or IDs.
    #[error("read-back verification failed for {}: {reason}", path.display())]
    VerificationFailed { path: PathBuf, reason: String },

    /// Failed to atomically rename a staged file into place or sync the directory.
    #[error("failed to swap rotated file {} into place: {source}", path.display())]
    Swap {
        path: PathBuf,
        #[source]
        source: io::Error,
    },

    /// The rotation commit journal is missing required fields, corrupted, or
    /// inconsistent with `data_dir`.
    #[error("invalid key-rotation commit journal {}: {reason}", path.display())]
    Journal { path: PathBuf, reason: String },
}

/// File-kind-specific verification metadata recorded in the commit journal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum JournalEntryKind {
    Snapshot { entry_count: u32, snapshot_id: u64 },
    Aof { record_count: u64 },
}

/// One planned atomic `(tmp -> target)` swap recorded in [`ROTATE_JOURNAL_FILE`].
#[derive(Debug, Clone, PartialEq, Eq)]
struct JournalEntry {
    shard_id: u16,
    tmp_name: String,
    target_name: String,
    kind: JournalEntryKind,
}

/// Discovered persistence files in a data directory, sorted by shard ID.
struct DiscoveredFiles {
    snapshots: Vec<(u16, PathBuf)>,
    aofs: Vec<(u16, PathBuf)>,
}

/// Tracks all staged `*.rotate.tmp` paths and deletes them on drop unless disarmed.
struct StageGuard {
    paths: Vec<PathBuf>,
    armed: bool,
}

impl StageGuard {
    fn new() -> Self {
        Self {
            paths: Vec::new(),
            armed: true,
        }
    }

    fn track(&mut self, path: PathBuf) {
        self.paths.push(path);
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for StageGuard {
    fn drop(&mut self) {
        if self.armed {
            for path in &self.paths {
                let _ = fs::remove_file(path);
            }
        }
    }
}

/// Rotates all encrypted snapshot and AOF files in `data_dir` from `old_key`
/// to `new_key` using a crash-safe, resumable two-phase commit.
///
/// The caller must ensure no `ember-server` instance holds `data_dir` open
/// while rotation runs.
///
/// # Phase 1 (Stage, Verify & Commit Journal)
/// Every discovered `shard-*.snap` and `shard-*.aof` is decrypted and verified
/// with `old_key`, written to a sibling `*.rotate.tmp` file with a fresh random
/// salt under `new_key`, fsynced, and read back end-to-end under `new_key`.
/// Snapshot `snapshot_id`s are preserved verbatim so AOF `Checkpoint` records
/// remain valid; legacy v6 encrypted AOFs are upgraded to v7 shard-bound AOFs.
/// Once every staged file is verified, [`ROTATE_JOURNAL_FILE`] is written
/// atomically and fsynced alongside `data_dir`. Any error before the commit
/// journal is durable removes all `*.rotate.tmp` files and leaves `data_dir`
/// untouched.
///
/// # Phase 2 (Resumable Atomic Swap)
/// [`StageGuard`] is disarmed before the first rename so a mid-swap failure
/// never deletes remaining verified `*.rotate.tmp` files. Every staged file is
/// atomically renamed over its live target, `data_dir` is fsynced, the commit
/// journal is removed, and `data_dir` is fsynced again.
///
/// If [`ROTATE_JOURNAL_FILE`] already exists on entry (from an interrupted
/// Phase 2 swap), this function validates the journal, verifies every file
/// under `new_key`, finishes any remaining renames idempotently, and removes
/// the journal.
pub fn rotate_data_dir(
    data_dir: &Path,
    old_key: &EncryptionKey,
    new_key: &EncryptionKey,
) -> Result<RotationReport, RotationError> {
    rotate_data_dir_with_renamer(data_dir, old_key, new_key, |from, to| fs::rename(from, to))
}

/// Internal implementation of [`rotate_data_dir`] parameterized by `rename_fn`
/// so tests can deterministically inject mid-Phase-2 rename failures.
fn rotate_data_dir_with_renamer(
    data_dir: &Path,
    old_key: &EncryptionKey,
    new_key: &EncryptionKey,
    mut rename_fn: impl FnMut(&Path, &Path) -> io::Result<()>,
) -> Result<RotationReport, RotationError> {
    if old_key.ct_eq(new_key) {
        return Err(RotationError::SameKey);
    }

    ensure_data_dir(data_dir)?;

    if let Some(journal_path) =
        format::pending_rotation_journal(data_dir).map_err(|source| RotationError::DataDir {
            path: data_dir.join(ROTATE_JOURNAL_FILE),
            source,
        })?
    {
        return resume_rotation(data_dir, &journal_path, new_key, rename_fn);
    }

    let discovered = discover_files(data_dir)?;
    let mut report = RotationReport::default();

    let total_files = discovered.snapshots.len() + discovered.aofs.len();
    if total_files == 0 {
        return Ok(report);
    }

    let mut guard = StageGuard::new();
    let mut entries: Vec<JournalEntry> = Vec::with_capacity(total_files);

    // Phase 1: stage and read-back verify every snapshot and AOF before any rename.
    for (shard_id, snap_path) in &discovered.snapshots {
        let tmp_path = rotate_tmp_path(snap_path);
        guard.track(tmp_path.clone());
        let (entry_count, snapshot_id) =
            stage_and_verify_snapshot(snap_path, &tmp_path, *shard_id, old_key, new_key)?;
        report.snapshots_rotated += 1;
        report.entries_rotated += u64::from(entry_count);
        let target_name = format!("shard-{shard_id}.snap");
        entries.push(JournalEntry {
            shard_id: *shard_id,
            tmp_name: format!("{target_name}{ROTATE_TMP_SUFFIX}"),
            target_name,
            kind: JournalEntryKind::Snapshot {
                entry_count,
                snapshot_id,
            },
        });
    }

    for (shard_id, aof_path) in &discovered.aofs {
        let tmp_path = rotate_tmp_path(aof_path);
        guard.track(tmp_path.clone());
        let record_count = stage_and_verify_aof(aof_path, &tmp_path, *shard_id, old_key, new_key)?;
        report.aofs_rotated += 1;
        report.records_rotated += record_count;
        let target_name = format!("shard-{shard_id}.aof");
        entries.push(JournalEntry {
            shard_id: *shard_id,
            tmp_name: format!("{target_name}{ROTATE_TMP_SUFFIX}"),
            target_name,
            kind: JournalEntryKind::Aof { record_count },
        });
    }

    // Commit point: persist and fsync the commit journal listing every swap,
    // plus fsync the directory so both staged files and the journal are durable.
    // If writing the journal fails, `guard` is still armed and cleans up all
    // staged files leaving `data_dir` untouched.
    let journal_path = data_dir.join(ROTATE_JOURNAL_FILE);
    write_commit_journal(data_dir, &journal_path, &entries)?;

    // Disarm StageGuard BEFORE entering Phase 2 so a mid-swap rename error on
    // file `k >= 1` never deletes the remaining verified `*.rotate.tmp` files.
    guard.disarm();

    // Phase 2: atomically swap every verified staged file over its live target.
    for entry in &entries {
        let tmp_path = data_dir.join(&entry.tmp_name);
        let target_path = data_dir.join(&entry.target_name);
        rename_fn(&tmp_path, &target_path).map_err(|source| RotationError::Swap {
            path: target_path,
            source,
        })?;
    }

    finalize_commit_journal(data_dir, &journal_path)?;

    Ok(report)
}

/// Resumes an interrupted Phase 2 key rotation described by `journal_path`.
///
/// Validates the journal checksum and entries, verifies every remaining staged
/// file and every already-swapped target file under `new_key` BEFORE mutating
/// disk state, finishes all remaining renames, fsyncs `data_dir`, and removes
/// the commit journal.
fn resume_rotation(
    data_dir: &Path,
    journal_path: &Path,
    new_key: &EncryptionKey,
    mut rename_fn: impl FnMut(&Path, &Path) -> io::Result<()>,
) -> Result<RotationReport, RotationError> {
    let entries = read_commit_journal(journal_path)?;

    let mut snapshots = Vec::new();
    let mut aofs = Vec::new();
    for entry in &entries {
        let target_path = data_dir.join(&entry.target_name);
        match entry.kind {
            JournalEntryKind::Snapshot { .. } => snapshots.push((entry.shard_id, target_path)),
            JournalEntryKind::Aof { .. } => aofs.push((entry.shard_id, target_path)),
        }
    }
    validate_manifest(data_dir, &snapshots, &aofs)?;

    let mut report = RotationReport::default();
    let mut remaining_swaps: Vec<(PathBuf, PathBuf)> = Vec::new();

    // Verify every entry under `new_key` before performing any remaining rename
    // so a wrong `new_key` or damaged staged file aborts without further changes.
    for entry in &entries {
        let tmp_path = data_dir.join(&entry.tmp_name);
        let target_path = data_dir.join(&entry.target_name);
        let tmp_exists = match fs::symlink_metadata(&tmp_path) {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    return Err(RotationError::Journal {
                        path: journal_path.to_path_buf(),
                        reason: format!(
                            "staged path {} must not be a symbolic link",
                            tmp_path.display()
                        ),
                    });
                }
                if !meta.is_file() {
                    return Err(RotationError::Journal {
                        path: journal_path.to_path_buf(),
                        reason: format!("staged path {} is not a regular file", tmp_path.display()),
                    });
                }
                true
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => false,
            Err(source) => {
                return Err(RotationError::DataDir {
                    path: tmp_path,
                    source,
                });
            }
        };

        match fs::symlink_metadata(&target_path) {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    return Err(RotationError::Journal {
                        path: journal_path.to_path_buf(),
                        reason: format!(
                            "target path {} must not be a symbolic link",
                            target_path.display()
                        ),
                    });
                }
                if !meta.is_file() {
                    return Err(RotationError::Journal {
                        path: journal_path.to_path_buf(),
                        reason: format!(
                            "target path {} is not a regular file",
                            target_path.display()
                        ),
                    });
                }
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound && tmp_exists => {}
            Err(source) => {
                return Err(RotationError::DataDir {
                    path: target_path,
                    source,
                });
            }
        }

        let path_to_verify = if tmp_exists { &tmp_path } else { &target_path };

        match entry.kind {
            JournalEntryKind::Snapshot {
                entry_count,
                snapshot_id,
            } => {
                verify_staged_snapshot(
                    &target_path,
                    path_to_verify,
                    entry.shard_id,
                    entry_count,
                    snapshot_id,
                    new_key,
                )?;
                report.snapshots_rotated += 1;
                report.entries_rotated += u64::from(entry_count);
            }
            JournalEntryKind::Aof { record_count } => {
                verify_staged_aof(
                    &target_path,
                    path_to_verify,
                    entry.shard_id,
                    record_count,
                    new_key,
                )?;
                report.aofs_rotated += 1;
                report.records_rotated += record_count;
            }
        }

        if tmp_exists {
            remaining_swaps.push((tmp_path, target_path));
        }
    }

    for (tmp_path, target_path) in &remaining_swaps {
        rename_fn(tmp_path, target_path).map_err(|source| RotationError::Swap {
            path: target_path.clone(),
            source,
        })?;
    }

    finalize_commit_journal(data_dir, journal_path)?;

    Ok(report)
}

/// Fsyncs `data_dir` after all renames complete, removes the commit journal,
/// and fsyncs `data_dir` again so journal removal is durable.
fn finalize_commit_journal(data_dir: &Path, journal_path: &Path) -> Result<(), RotationError> {
    sync_dir(data_dir)?;
    fs::remove_file(journal_path).map_err(|source| RotationError::Swap {
        path: journal_path.to_path_buf(),
        source,
    })?;
    sync_dir(data_dir)?;
    Ok(())
}

/// Encodes `entries` with a trailing CRC32 checksum, atomically writes and
/// fsyncs [`ROTATE_JOURNAL_FILE`], and fsyncs `data_dir`.
fn write_commit_journal(
    data_dir: &Path,
    journal_path: &Path,
    entries: &[JournalEntry],
) -> Result<(), RotationError> {
    let mut body = String::with_capacity(64 + entries.len() * 64);
    body.push_str(JOURNAL_MAGIC);
    body.push('\n');
    for entry in entries {
        match entry.kind {
            JournalEntryKind::Snapshot {
                entry_count,
                snapshot_id,
            } => {
                body.push_str(&format!(
                    "snap {} {} {} {} {}\n",
                    entry.shard_id, entry.tmp_name, entry.target_name, entry_count, snapshot_id
                ));
            }
            JournalEntryKind::Aof { record_count } => {
                body.push_str(&format!(
                    "aof {} {} {} {}\n",
                    entry.shard_id, entry.tmp_name, entry.target_name, record_count
                ));
            }
        }
    }
    let crc = format::crc32(body.as_bytes());
    body.push_str(&format!("crc32={crc:08x}\n"));

    let tmp_path = data_dir.join(ROTATE_JOURNAL_TMP_FILE);
    format::write_atomic_private(journal_path, &tmp_path, body.as_bytes()).map_err(|source| {
        RotationError::Swap {
            path: journal_path.to_path_buf(),
            source,
        }
    })?;
    sync_dir(data_dir)?;
    Ok(())
}

/// Reads, checksum-verifies, and strictly parses [`ROTATE_JOURNAL_FILE`].
fn read_commit_journal(journal_path: &Path) -> Result<Vec<JournalEntry>, RotationError> {
    let journal_err = |reason: String| RotationError::Journal {
        path: journal_path.to_path_buf(),
        reason,
    };

    let meta = fs::symlink_metadata(journal_path).map_err(|source| RotationError::DataDir {
        path: journal_path.to_path_buf(),
        source,
    })?;
    if meta.file_type().is_symlink() {
        return Err(journal_err(
            "commit journal must not be a symbolic link".into(),
        ));
    }
    if !meta.is_file() {
        return Err(journal_err("commit journal is not a regular file".into()));
    }
    if meta.len() > MAX_JOURNAL_BYTES {
        return Err(journal_err(format!(
            "commit journal size {} exceeds maximum {MAX_JOURNAL_BYTES}",
            meta.len()
        )));
    }

    let raw = fs::read_to_string(journal_path)
        .map_err(|e| journal_err(format!("failed to read journal: {e}")))?;

    let trimmed_end = raw.trim_end_matches('\n');
    let Some(crc_pos) = trimmed_end.rfind("\ncrc32=") else {
        return Err(journal_err("missing trailing crc32 checksum line".into()));
    };
    let body = &raw[..crc_pos + 1];
    let crc_line = &trimmed_end[crc_pos + 1..];
    let Some(hex) = crc_line.strip_prefix("crc32=") else {
        return Err(journal_err("malformed crc32 checksum line".into()));
    };
    if hex.len() != 8 {
        return Err(journal_err(format!("malformed crc32 checksum '{hex}'")));
    }
    let expected_crc = u32::from_str_radix(hex, 16)
        .map_err(|_| journal_err(format!("malformed crc32 checksum '{hex}'")))?;
    let actual_crc = format::crc32(body.as_bytes());
    if actual_crc != expected_crc {
        return Err(journal_err(format!(
            "checksum mismatch (expected {expected_crc:#010x}, got {actual_crc:#010x})"
        )));
    }

    let mut lines = body.lines();
    let Some(magic) = lines.next() else {
        return Err(journal_err("empty commit journal".into()));
    };
    if magic != JOURNAL_MAGIC {
        return Err(journal_err(format!("unexpected journal header '{magic}'")));
    }

    let mut entries = Vec::new();
    let mut seen_targets = HashSet::new();

    for line in lines {
        let parts: Vec<&str> = line.split(' ').collect();
        let entry = match parts.as_slice() {
            ["snap", id_str, tmp_name, target_name, count_str, snap_id_str] => {
                let shard_id = parse_journal_shard_id(id_str, journal_path)?;
                let expected_target = format!("shard-{shard_id}.snap");
                let expected_tmp = format!("{expected_target}{ROTATE_TMP_SUFFIX}");
                if *target_name != expected_target || *tmp_name != expected_tmp {
                    return Err(journal_err(format!(
                        "invalid snapshot swap names '{tmp_name}' -> '{target_name}'"
                    )));
                }
                let entry_count = count_str
                    .parse::<u32>()
                    .map_err(|_| journal_err(format!("invalid entry count '{count_str}'")))?;
                let snapshot_id = snap_id_str
                    .parse::<u64>()
                    .map_err(|_| journal_err(format!("invalid snapshot_id '{snap_id_str}'")))?;
                JournalEntry {
                    shard_id,
                    tmp_name: expected_tmp,
                    target_name: expected_target,
                    kind: JournalEntryKind::Snapshot {
                        entry_count,
                        snapshot_id,
                    },
                }
            }
            ["aof", id_str, tmp_name, target_name, count_str] => {
                let shard_id = parse_journal_shard_id(id_str, journal_path)?;
                let expected_target = format!("shard-{shard_id}.aof");
                let expected_tmp = format!("{expected_target}{ROTATE_TMP_SUFFIX}");
                if *target_name != expected_target || *tmp_name != expected_tmp {
                    return Err(journal_err(format!(
                        "invalid aof swap names '{tmp_name}' -> '{target_name}'"
                    )));
                }
                let record_count = count_str
                    .parse::<u64>()
                    .map_err(|_| journal_err(format!("invalid record count '{count_str}'")))?;
                JournalEntry {
                    shard_id,
                    tmp_name: expected_tmp,
                    target_name: expected_target,
                    kind: JournalEntryKind::Aof { record_count },
                }
            }
            _ => {
                return Err(journal_err(format!("malformed journal entry '{line}'")));
            }
        };

        if !seen_targets.insert(entry.target_name.clone()) {
            return Err(journal_err(format!(
                "duplicate swap target '{}'",
                entry.target_name
            )));
        }
        entries.push(entry);
    }

    if entries.is_empty() {
        return Err(journal_err(
            "commit journal contains no swap entries".into(),
        ));
    }

    Ok(entries)
}

fn parse_journal_shard_id(id_str: &str, journal_path: &Path) -> Result<u16, RotationError> {
    let id = id_str.parse::<u16>().map_err(|_| RotationError::Journal {
        path: journal_path.to_path_buf(),
        reason: format!("invalid shard_id '{id_str}'"),
    })?;
    if id.to_string() != id_str {
        return Err(RotationError::Journal {
            path: journal_path.to_path_buf(),
            reason: format!("non-canonical shard_id '{id_str}'"),
        });
    }
    Ok(id)
}

fn ensure_data_dir(data_dir: &Path) -> Result<(), RotationError> {
    let meta = fs::symlink_metadata(data_dir).map_err(|source| RotationError::DataDir {
        path: data_dir.to_path_buf(),
        source,
    })?;
    if meta.file_type().is_symlink() {
        return Err(RotationError::DataDir {
            path: data_dir.to_path_buf(),
            source: io::Error::new(
                io::ErrorKind::InvalidInput,
                "data directory must not be a symbolic link",
            ),
        });
    }
    if !meta.is_dir() {
        return Err(RotationError::DataDir {
            path: data_dir.to_path_buf(),
            source: io::Error::new(io::ErrorKind::NotADirectory, "path is not a directory"),
        });
    }
    Ok(())
}

/// Returns `<path>.rotate.tmp` for a live persistence file path.
fn rotate_tmp_path(path: &Path) -> PathBuf {
    let mut os = path.as_os_str().to_os_string();
    os.push(ROTATE_TMP_SUFFIX);
    PathBuf::from(os)
}

/// Discovers and validates all `shard-*.snap` and `shard-*.aof` files in
/// `data_dir`, checking them against the `shards` manifest if present.
fn discover_files(data_dir: &Path) -> Result<DiscoveredFiles, RotationError> {
    ensure_data_dir(data_dir)?;

    let mut snapshots = Vec::new();
    let mut aofs = Vec::new();

    let entries = fs::read_dir(data_dir).map_err(|source| RotationError::DataDir {
        path: data_dir.to_path_buf(),
        source,
    })?;

    for entry in entries {
        let entry = entry.map_err(|source| RotationError::DataDir {
            path: data_dir.to_path_buf(),
            source,
        })?;
        let path = entry.path();
        let file_name = entry.file_name();
        let lossy = file_name.to_string_lossy();

        if !lossy.starts_with("shard-") {
            continue;
        }
        let is_snap = lossy.ends_with(".snap");
        let is_aof = lossy.ends_with(".aof");
        if !is_snap && !is_aof {
            continue;
        }

        let name = file_name
            .into_string()
            .map_err(|_| RotationError::InvalidFileName {
                path: path.clone(),
                reason: "filename is not valid UTF-8".into(),
            })?;

        let suffix = if is_snap { ".snap" } else { ".aof" };
        let id_str = &name["shard-".len()..name.len() - suffix.len()];
        let shard_id = parse_canonical_shard_id(id_str, &path)?;

        let file_meta = fs::symlink_metadata(&path).map_err(|source| RotationError::DataDir {
            path: path.clone(),
            source,
        })?;
        if file_meta.file_type().is_symlink() {
            return Err(RotationError::InvalidFileName {
                path,
                reason: "refusing to follow symbolic link".into(),
            });
        }
        if !file_meta.is_file() {
            return Err(RotationError::InvalidFileName {
                path,
                reason: "expected a regular file".into(),
            });
        }

        if is_snap {
            snapshots.push((shard_id, path));
        } else {
            aofs.push((shard_id, path));
        }
    }

    snapshots.sort_by_key(|(id, _)| *id);
    aofs.sort_by_key(|(id, _)| *id);

    validate_manifest(data_dir, &snapshots, &aofs)?;

    Ok(DiscoveredFiles { snapshots, aofs })
}

/// Parses a canonical decimal `u16` shard ID (no leading zeros, signs, or whitespace).
fn parse_canonical_shard_id(id_str: &str, path: &Path) -> Result<u16, RotationError> {
    let id = id_str
        .parse::<u16>()
        .map_err(|_| RotationError::InvalidFileName {
            path: path.to_path_buf(),
            reason: format!("invalid shard ID '{id_str}' (expected 0..={})", u16::MAX),
        })?;
    if id.to_string() != id_str {
        return Err(RotationError::InvalidFileName {
            path: path.to_path_buf(),
            reason: format!("non-canonical shard ID '{id_str}' (expected '{id}')"),
        });
    }
    Ok(id)
}

/// Validates discovered shard files against `data_dir/shards` if the manifest exists.
fn validate_manifest(
    data_dir: &Path,
    snapshots: &[(u16, PathBuf)],
    aofs: &[(u16, PathBuf)],
) -> Result<(), RotationError> {
    let manifest_path = data_dir.join(MANIFEST_FILE);
    match fs::symlink_metadata(&manifest_path) {
        Ok(meta) if meta.file_type().is_symlink() => {
            return Err(RotationError::Manifest {
                path: manifest_path,
                reason: "manifest must not be a symbolic link".into(),
            });
        }
        Ok(meta) if !meta.is_file() => {
            return Err(RotationError::Manifest {
                path: manifest_path,
                reason: "manifest is not a regular file".into(),
            });
        }
        Ok(_) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => {
            return Err(RotationError::Manifest {
                path: manifest_path,
                reason: format!("failed to inspect manifest: {e}"),
            });
        }
    }
    let contents = match fs::read_to_string(&manifest_path) {
        Ok(c) => c,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => {
            return Err(RotationError::Manifest {
                path: manifest_path,
                reason: format!("failed to read manifest: {e}"),
            });
        }
    };

    let expected_shards =
        contents
            .trim()
            .parse::<usize>()
            .map_err(|_| RotationError::Manifest {
                path: manifest_path.clone(),
                reason: "manifest does not contain a valid shard count".into(),
            })?;

    if expected_shards == 0 || expected_shards > usize::from(u16::MAX) {
        return Err(RotationError::Manifest {
            path: manifest_path,
            reason: format!(
                "manifest shard count {expected_shards} is out of valid range 1..={}",
                u16::MAX
            ),
        });
    }

    let mut present_shards = BTreeSet::new();
    for (id, path) in snapshots.iter().chain(aofs.iter()) {
        if usize::from(*id) >= expected_shards {
            return Err(RotationError::Manifest {
                path: manifest_path,
                reason: format!(
                    "found {} (shard {id}), but manifest declares {expected_shards} shard(s)",
                    path.display()
                ),
            });
        }
        present_shards.insert(*id);
    }

    // If any shard has persistence files on disk, every shard declared by the
    // manifest must be represented so partial/incomplete shard sets are caught.
    if !present_shards.is_empty() && present_shards.len() < expected_shards {
        let missing: Vec<u16> = (0..expected_shards as u16)
            .filter(|id| !present_shards.contains(id))
            .collect();
        return Err(RotationError::Manifest {
            path: manifest_path,
            reason: format!(
                "manifest declares {expected_shards} shard(s), but shard(s) {missing:?} have no persistence files"
            ),
        });
    }

    Ok(())
}

/// Maps a [`FormatError`] while rotating a snapshot, promoting
/// [`FormatError::NotEncrypted`] to [`RotationError::PlaintextFile`].
fn map_snap_err(path: &Path, err: FormatError) -> RotationError {
    match err {
        FormatError::NotEncrypted => RotationError::PlaintextFile {
            path: path.to_path_buf(),
        },
        source => RotationError::Snapshot {
            path: path.to_path_buf(),
            source,
        },
    }
}

/// Maps a [`FormatError`] while rotating an AOF, promoting
/// [`FormatError::NotEncrypted`] to [`RotationError::PlaintextFile`].
fn map_aof_err(path: &Path, err: FormatError) -> RotationError {
    match err {
        FormatError::NotEncrypted => RotationError::PlaintextFile {
            path: path.to_path_buf(),
        },
        source => RotationError::Aof {
            path: path.to_path_buf(),
            source,
        },
    }
}

/// Stages a freshly encrypted snapshot at `tmp_path`, fsyncs it, and verifies
/// it end-to-end by reading every entry and trailer back under `new_key`.
///
/// Preserves the exact `shard_id` and `snapshot_id` from the source snapshot.
fn stage_and_verify_snapshot(
    src_path: &Path,
    tmp_path: &Path,
    expected_shard_id: u16,
    old_key: &EncryptionKey,
    new_key: &EncryptionKey,
) -> Result<(u32, u64), RotationError> {
    let (entry_count, snapshot_id) =
        stage_snapshot(src_path, tmp_path, expected_shard_id, old_key, new_key)
            .map_err(|e| map_snap_err(src_path, e))?;

    verify_staged_snapshot(
        src_path,
        tmp_path,
        expected_shard_id,
        entry_count,
        snapshot_id,
        new_key,
    )?;

    Ok((entry_count, snapshot_id))
}

/// Decrypts `src_path` under `old_key`, verifies every entry frame and trailer
/// (`shard_id`, `entry_count`, `crc32`, `snapshot_id`, AEAD tags), writes a
/// freshly encrypted copy with a new random salt to `tmp_path` under `new_key`,
/// and fsyncs `tmp_path`.
fn stage_snapshot(
    src_path: &Path,
    tmp_path: &Path,
    expected_shard_id: u16,
    old_key: &EncryptionKey,
    new_key: &EncryptionKey,
) -> Result<(u32, u64), FormatError> {
    let mut reader = BufReader::new(File::open(src_path)?);
    let (mut old_codec, _) = frame::read_header(&mut reader, format::SNAP_MAGIC, Some(old_key))?;
    let header_shard_id = format::read_u16(&mut reader)?;
    if header_shard_id != expected_shard_id {
        return Err(FormatError::InvalidData(format!(
            "snapshot shard_id {header_shard_id} does not match expected {expected_shard_id}"
        )));
    }

    let tmp_file = format::create_private_temp_file(tmp_path)?;
    let mut writer = BufWriter::new(tmp_file);

    let mut new_header = Vec::with_capacity(frame::ENCRYPTED_HEADER_LEN + 2);
    let mut new_codec = frame::write_header(&mut new_header, format::SNAP_MAGIC, Some(new_key))?;
    format::write_u16(&mut new_header, expected_shard_id)?;
    writer.write_all(&new_header)?;

    let mut old_hasher = crc32fast::Hasher::new();
    let mut new_hasher = crc32fast::Hasher::new();
    let mut entry_count: u32 = 0;
    let mut read_buf = Zeroizing::new(Vec::new());
    let mut sealed_buf = Vec::new();

    loop {
        format::clear_plain_buf(&mut read_buf);
        match frame::read_frame(&mut reader, &mut read_buf)? {
            (Frame::End | Frame::Torn, _) => return Err(FormatError::UnexpectedEof),
            (Frame::Body, _) if read_buf.is_empty() => break,
            (Frame::Body, _) => {
                old_hasher.update(&read_buf);
                entry_count = entry_count.checked_add(1).ok_or_else(|| {
                    FormatError::InvalidData("snapshot entry count overflow".into())
                })?;
                let res = (|| -> Result<(), FormatError> {
                    let plain = old_codec.open(&mut read_buf)?;
                    let new_body = new_codec.seal_with_scratch(plain, &mut sealed_buf)?;
                    new_hasher.update(new_body);
                    frame::write_frame_to(&mut writer, new_body)?;
                    Ok(())
                })();
                format::clear_plain_buf(&mut read_buf);
                res?;
            }
        }
    }

    // Read and authenticate the old trailer frame.
    format::clear_plain_buf(&mut read_buf);
    let (Frame::Body, _) = frame::read_frame(&mut reader, &mut read_buf)? else {
        return Err(FormatError::UnexpectedEof);
    };
    let old_crc = old_hasher.finalize();
    let trailer_res = old_codec.open(&mut read_buf).and_then(|fields| {
        snapshot::parse_trailer(fields, expected_shard_id, entry_count, old_crc)
    });
    format::clear_plain_buf(&mut read_buf);
    let snapshot_id = trailer_res?;

    // Reject trailing data after the trailer frame.
    let (after_trailer, _) = frame::read_frame(&mut reader, &mut read_buf)?;
    format::clear_plain_buf(&mut read_buf);
    if after_trailer != Frame::End {
        return Err(FormatError::InvalidData(
            "snapshot contains trailing data after trailer".into(),
        ));
    }

    // Write empty sentinel frame followed by the new sealed trailer preserving `snapshot_id`.
    let new_crc = new_hasher.finalize();
    snapshot::write_trailer(
        &mut writer,
        &mut new_codec,
        &mut sealed_buf,
        entry_count,
        new_crc,
        expected_shard_id,
        snapshot_id,
    )?;

    let file = writer
        .into_inner()
        .map_err(|e| FormatError::Io(e.into_error()))?;
    file.sync_all()?;

    Ok((entry_count, snapshot_id))
}

/// Reads back a staged snapshot file using [`SnapshotReader`] under `new_key`
/// and verifies every entry, `shard_id`, entry count, and `snapshot_id`.
fn verify_staged_snapshot(
    src_path: &Path,
    tmp_path: &Path,
    expected_shard_id: u16,
    expected_entries: u32,
    expected_snapshot_id: u64,
    new_key: &EncryptionKey,
) -> Result<(), RotationError> {
    let snap_err = |source: FormatError| RotationError::Snapshot {
        path: src_path.to_path_buf(),
        source,
    };
    let verify_err = |reason: String| RotationError::VerificationFailed {
        path: src_path.to_path_buf(),
        reason,
    };

    let mut reader = SnapshotReader::open_encrypted(tmp_path, new_key).map_err(snap_err)?;

    if reader.shard_id != expected_shard_id {
        return Err(verify_err(format!(
            "staged snapshot shard_id {} != expected {expected_shard_id}",
            reader.shard_id
        )));
    }

    let mut verified_entries: u32 = 0;
    while reader.read_entry().map_err(snap_err)?.is_some() {
        verified_entries = verified_entries
            .checked_add(1)
            .ok_or_else(|| verify_err("staged snapshot entry count overflow".into()))?;
    }

    let verified_snapshot_id = reader.verify_footer().map_err(snap_err)?;

    if verified_entries != expected_entries {
        return Err(verify_err(format!(
            "staged snapshot holds {verified_entries} entries, expected {expected_entries}"
        )));
    }

    if verified_snapshot_id != expected_snapshot_id {
        return Err(verify_err(format!(
            "staged snapshot_id {verified_snapshot_id} != expected {expected_snapshot_id}"
        )));
    }

    Ok(())
}

/// Stages a freshly encrypted v7 shard-bound AOF at `tmp_path`, fsyncs it, and
/// verifies it end-to-end by reading every record back under `new_key`.
fn stage_and_verify_aof(
    src_path: &Path,
    tmp_path: &Path,
    expected_shard_id: u16,
    old_key: &EncryptionKey,
    new_key: &EncryptionKey,
) -> Result<u64, RotationError> {
    let record_count = stage_aof(src_path, tmp_path, expected_shard_id, old_key, new_key)
        .map_err(|e| map_aof_err(src_path, e))?;

    verify_staged_aof(src_path, tmp_path, expected_shard_id, record_count, new_key)?;

    Ok(record_count)
}

/// Decrypts `src_path` (v6 legacy or v7 shard-bound encrypted AOF) under
/// `old_key`, validates every record, writes a fresh v7 shard-bound AOF to
/// `tmp_path` under `new_key` with a new random salt, and fsyncs `tmp_path`.
fn stage_aof(
    src_path: &Path,
    tmp_path: &Path,
    expected_shard_id: u16,
    old_key: &EncryptionKey,
    new_key: &EncryptionKey,
) -> Result<u64, FormatError> {
    let src_file = File::open(src_path)?;
    let file_len = src_file.metadata()?.len();

    let tmp_file = format::create_private_temp_file(tmp_path)?;
    let mut writer = BufWriter::new(tmp_file);

    let mut new_header = Vec::with_capacity(frame::SHARD_BOUND_ENCRYPTED_HEADER_LEN);
    let mut new_codec = frame::write_header_with_shard(
        &mut new_header,
        format::AOF_MAGIC,
        Some(new_key),
        Some(expected_shard_id),
    )?;
    writer.write_all(&new_header)?;

    let mut record_count: u64 = 0;

    if file_len > 0 {
        let mut reader = BufReader::new(src_file);
        let (mut old_codec, header_len, _) = frame::read_header_with_shard(
            &mut reader,
            format::AOF_MAGIC,
            Some(old_key),
            Some(expected_shard_id),
        )?;
        let mut valid_len = header_len as u64;
        let mut read_buf = Zeroizing::new(Vec::new());
        let mut sealed_buf = Vec::new();

        loop {
            format::clear_plain_buf(&mut read_buf);
            match frame::read_frame(&mut reader, &mut read_buf)? {
                (Frame::End, _) => break,
                (Frame::Torn, _) => {
                    if record_count == 0 {
                        // No frame was authenticated under `old_key`, so refuse
                        // to silently drop trailing bytes without key proof.
                        return Err(FormatError::UnexpectedEof);
                    }
                    warn!(
                        path = %src_path.display(),
                        shard_id = expected_shard_id,
                        dropped_bytes = file_len.saturating_sub(valid_len),
                        "aof ends with a torn tail; dropping incomplete trailing record during key rotation"
                    );
                    break;
                }
                (Frame::Body, consumed) => {
                    let res = (|| -> Result<(), FormatError> {
                        let plain = old_codec.open(&mut read_buf)?;
                        let _record = AofRecord::from_bytes(plain)?;
                        let new_body = new_codec.seal_with_scratch(plain, &mut sealed_buf)?;
                        frame::write_frame_to(&mut writer, new_body)?;
                        Ok(())
                    })();
                    format::clear_plain_buf(&mut read_buf);
                    res?;
                    valid_len += consumed as u64;
                    record_count += 1;
                }
            }
        }
    }

    let file = writer
        .into_inner()
        .map_err(|e| FormatError::Io(e.into_error()))?;
    file.sync_all()?;

    Ok(record_count)
}

/// Reads back a staged AOF file under `new_key`, asserting v7 shard-bound
/// header integrity, clean `Frame::End`, full record decoding, and record count
/// parity.
fn verify_staged_aof(
    src_path: &Path,
    tmp_path: &Path,
    expected_shard_id: u16,
    expected_records: u64,
    new_key: &EncryptionKey,
) -> Result<(), RotationError> {
    let aof_err = |source: FormatError| RotationError::Aof {
        path: src_path.to_path_buf(),
        source,
    };
    let verify_err = |reason: String| RotationError::VerificationFailed {
        path: src_path.to_path_buf(),
        reason,
    };

    let file = File::open(tmp_path).map_err(|e| aof_err(FormatError::Io(e)))?;
    let mut reader = BufReader::new(file);
    let (mut codec, _, file_shard_id) = frame::read_header_with_shard(
        &mut reader,
        format::AOF_MAGIC,
        Some(new_key),
        Some(expected_shard_id),
    )
    .map_err(aof_err)?;

    if file_shard_id != Some(expected_shard_id) {
        return Err(verify_err(format!(
            "staged aof header shard_id {file_shard_id:?} != Some({expected_shard_id})"
        )));
    }

    let mut verified_records: u64 = 0;
    let mut buf = Zeroizing::new(Vec::new());
    loop {
        format::clear_plain_buf(&mut buf);
        match frame::read_frame(&mut reader, &mut buf).map_err(aof_err)? {
            (Frame::End, _) => break,
            (Frame::Torn, _) => {
                return Err(verify_err("staged aof ended with a torn frame".into()));
            }
            (Frame::Body, _) => {
                let res = codec.open(&mut buf).and_then(AofRecord::from_bytes);
                format::clear_plain_buf(&mut buf);
                res.map_err(aof_err)?;
                verified_records += 1;
            }
        }
    }

    if verified_records != expected_records {
        return Err(verify_err(format!(
            "staged aof holds {verified_records} records, expected {expected_records}"
        )));
    }

    Ok(())
}

/// Fsyncs `data_dir` on Unix so atomic renames survive power loss.
fn sync_dir(data_dir: &Path) -> Result<(), RotationError> {
    #[cfg(unix)]
    {
        let dir = File::open(data_dir).map_err(|source| RotationError::Swap {
            path: data_dir.to_path_buf(),
            source,
        })?;
        dir.sync_all().map_err(|source| RotationError::Swap {
            path: data_dir.to_path_buf(),
            source,
        })?;
    }
    #[cfg(not(unix))]
    {
        let _ = data_dir;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    use bytes::Bytes;

    use crate::aof::{self, AofRecord, AofWriter};
    use crate::manifest;
    use crate::recovery::{self, Recover};
    use crate::snapshot::{self, SnapEntry, SnapValue, SnapshotWriter};

    #[derive(Default)]
    struct Recorded {
        restored: Vec<(String, SnapValue, Option<Duration>)>,
        applied: Vec<AofRecord>,
    }

    impl Recover for Recorded {
        fn restore(&mut self, key: String, value: SnapValue, ttl: Option<Duration>) {
            self.restored.push((key, value, ttl));
        }

        fn apply(&mut self, record: AofRecord) {
            self.applied.push(record);
        }
    }

    fn old_key() -> EncryptionKey {
        EncryptionKey::from_bytes([0x11; 32])
    }

    fn new_key() -> EncryptionKey {
        EncryptionKey::from_bytes([0x22; 32])
    }

    fn write_encrypted_snapshot(
        dir: &Path,
        shard_id: u16,
        key: &EncryptionKey,
        entries: &[SnapEntry],
    ) -> u64 {
        let mut writer =
            SnapshotWriter::create_encrypted(snapshot::snapshot_path(dir, shard_id), shard_id, key)
                .unwrap();
        for entry in entries {
            writer.write_entry(entry).unwrap();
        }
        writer.finish().unwrap()
    }

    fn write_encrypted_v7_aof(
        dir: &Path,
        shard_id: u16,
        key: &EncryptionKey,
        records: &[AofRecord],
    ) {
        let path = aof::aof_path(dir, shard_id);
        let mut writer = AofWriter::open_encrypted_for_shard(&path, key.clone(), shard_id).unwrap();
        for record in records {
            writer.write_record(record).unwrap();
        }
        writer.sync().unwrap();
    }

    fn has_rotate_tmp_files(dir: &Path) -> bool {
        fs::read_dir(dir)
            .unwrap()
            .filter_map(Result::ok)
            .any(|e| e.file_name().to_string_lossy().ends_with(ROTATE_TMP_SUFFIX))
    }

    #[test]
    fn rotates_multi_shard_snapshots_and_v7_aofs_preserving_snapshot_ids() {
        let dir = tempfile::tempdir().unwrap();
        let old = old_key();
        let new = new_key();
        manifest::check_shard_count(dir.path(), 2).unwrap();

        let future_ms = aof::unix_now_ms() + 120_000;
        let snap0_id = write_encrypted_snapshot(
            dir.path(),
            0,
            &old,
            &[
                SnapEntry {
                    key: "k0".into(),
                    value: SnapValue::String(Bytes::from("v0")),
                    expires_at_ms: 0,
                },
                SnapEntry {
                    key: "k0_ttl".into(),
                    value: SnapValue::String(Bytes::from("expiring")),
                    expires_at_ms: future_ms,
                },
            ],
        );
        let snap1_id = write_encrypted_snapshot(
            dir.path(),
            1,
            &old,
            &[SnapEntry {
                key: "k1".into(),
                value: SnapValue::String(Bytes::from("v1")),
                expires_at_ms: 0,
            }],
        );

        let aof0_post = AofRecord::Set {
            key: "after0".into(),
            value: Bytes::from("new0"),
            expire_ms: -1,
        };
        let aof1_post = AofRecord::Del { key: "k1".into() };

        // Include pre-checkpoint records + Checkpoint(snap_id) + post-checkpoint records
        // to prove snapshot_id is preserved across rotation.
        write_encrypted_v7_aof(
            dir.path(),
            0,
            &old,
            &[
                AofRecord::Checkpoint {
                    snapshot_id: snap0_id ^ 1,
                },
                AofRecord::Set {
                    key: "stale0".into(),
                    value: Bytes::from("should_not_replay"),
                    expire_ms: -1,
                },
                AofRecord::Checkpoint {
                    snapshot_id: snap0_id,
                },
                aof0_post.clone(),
            ],
        );
        write_encrypted_v7_aof(
            dir.path(),
            1,
            &old,
            &[
                AofRecord::Checkpoint {
                    snapshot_id: snap1_id,
                },
                aof1_post.clone(),
            ],
        );

        let report = rotate_data_dir(dir.path(), &old, &new).unwrap();
        assert_eq!(
            report,
            RotationReport {
                snapshots_rotated: 2,
                aofs_rotated: 2,
                entries_rotated: 3,
                records_rotated: 6,
            }
        );
        assert!(!has_rotate_tmp_files(dir.path()));

        // Verify snapshot_id preserved verbatim.
        let r0 =
            SnapshotReader::open_encrypted(snapshot::snapshot_path(dir.path(), 0), &new).unwrap();
        assert_eq!(r0.verify_footer().unwrap(), snap0_id);
        let r1 =
            SnapshotReader::open_encrypted(snapshot::snapshot_path(dir.path(), 1), &new).unwrap();
        assert_eq!(r1.verify_footer().unwrap(), snap1_id);

        // Full recovery succeeds under new_key and respects Checkpoint matching snap_id.
        let mut target0 = Recorded::default();
        let res0 = recovery::recover_shard_encrypted(dir.path(), 0, &new, &mut target0).unwrap();
        assert!(res0.loaded_snapshot && res0.replayed_aof);
        assert!(!res0.stale_aof && !res0.unanchored_aof);
        assert_eq!(target0.restored.len(), 2);
        assert_eq!(target0.applied, vec![aof0_post]);

        let mut target1 = Recorded::default();
        let res1 = recovery::recover_shard_encrypted(dir.path(), 1, &new, &mut target1).unwrap();
        assert!(res1.loaded_snapshot && res1.replayed_aof);
        assert!(!res1.stale_aof && !res1.unanchored_aof);
        assert_eq!(target1.restored.len(), 1);
        assert_eq!(target1.applied, vec![aof1_post]);

        // Recovery under old_key must fail on both shards.
        let mut fail0 = Recorded::default();
        assert!(recovery::recover_shard_encrypted(dir.path(), 0, &old, &mut fail0).is_err());
        let mut fail1 = Recorded::default();
        assert!(recovery::recover_shard_encrypted(dir.path(), 1, &old, &mut fail1).is_err());
    }

    #[test]
    fn upgrades_legacy_v6_encrypted_aof_to_v7_shard_bound() {
        let dir = tempfile::tempdir().unwrap();
        let old = old_key();
        let new = new_key();

        let aof_path = aof::aof_path(dir.path(), 0);
        {
            let mut writer = AofWriter::open_encrypted(&aof_path, old.clone()).unwrap();
            writer
                .write_record(&AofRecord::Set {
                    key: "legacy".into(),
                    value: Bytes::from("v6"),
                    expire_ms: -1,
                })
                .unwrap();
            writer.sync().unwrap();
        }
        // Confirm source file starts with version 6 header.
        let raw_before = fs::read(&aof_path).unwrap();
        assert_eq!(raw_before[4], frame::VERSION);

        let report = rotate_data_dir(dir.path(), &old, &new).unwrap();
        assert_eq!(report.aofs_rotated, 1);
        assert_eq!(report.records_rotated, 1);

        // Confirm rotated file is now version 7 shard-bound to shard 0.
        let raw_after = fs::read(&aof_path).unwrap();
        assert_eq!(raw_after[4], frame::VERSION_SHARD_BOUND);
        assert_eq!(u16::from_le_bytes([raw_after[6], raw_after[7]]), 0);

        // Copying shard-0.aof to shard-1.aof must now be rejected.
        let shard1_path = aof::aof_path(dir.path(), 1);
        fs::copy(&aof_path, &shard1_path).unwrap();
        let mut target = Recorded::default();
        assert!(recovery::recover_shard_encrypted(dir.path(), 1, &new, &mut target).is_err());

        // Shard 0 recovers cleanly under new_key.
        let res = recovery::recover_shard_encrypted(dir.path(), 0, &new, &mut target).unwrap();
        assert!(res.replayed_aof);
        assert_eq!(target.applied.len(), 1);
    }

    #[test]
    fn wrong_old_key_fails_leaving_originals_byte_identical_and_no_tmp_files() {
        let dir = tempfile::tempdir().unwrap();
        let real_old = old_key();
        let wrong_old = EncryptionKey::from_bytes([0x99; 32]);
        let new = new_key();

        write_encrypted_snapshot(
            dir.path(),
            0,
            &real_old,
            &[SnapEntry {
                key: "a".into(),
                value: SnapValue::String(Bytes::from("b")),
                expires_at_ms: 0,
            }],
        );
        write_encrypted_v7_aof(
            dir.path(),
            0,
            &real_old,
            &[AofRecord::Del { key: "a".into() }],
        );

        let snap_path = snapshot::snapshot_path(dir.path(), 0);
        let aof_path = aof::aof_path(dir.path(), 0);
        let snap_before = fs::read(&snap_path).unwrap();
        let aof_before = fs::read(&aof_path).unwrap();

        let err = rotate_data_dir(dir.path(), &wrong_old, &new).unwrap_err();
        assert!(
            matches!(
                err,
                RotationError::Snapshot {
                    source: FormatError::DecryptionFailed,
                    ..
                }
            ),
            "expected DecryptionFailed, got {err:?}"
        );
        assert_eq!(fs::read(&snap_path).unwrap(), snap_before);
        assert_eq!(fs::read(&aof_path).unwrap(), aof_before);
        assert!(!has_rotate_tmp_files(dir.path()));
    }

    #[test]
    fn corrupt_second_shard_fails_phase1_leaving_shard0_untouched() {
        let dir = tempfile::tempdir().unwrap();
        let old = old_key();
        let new = new_key();

        write_encrypted_snapshot(
            dir.path(),
            0,
            &old,
            &[SnapEntry {
                key: "good".into(),
                value: SnapValue::String(Bytes::from("data")),
                expires_at_ms: 0,
            }],
        );
        write_encrypted_snapshot(
            dir.path(),
            1,
            &old,
            &[SnapEntry {
                key: "bad".into(),
                value: SnapValue::String(Bytes::from("corrupt")),
                expires_at_ms: 0,
            }],
        );

        let snap0_path = snapshot::snapshot_path(dir.path(), 0);
        let snap1_path = snapshot::snapshot_path(dir.path(), 1);
        let snap0_before = fs::read(&snap0_path).unwrap();

        // Corrupt a byte inside shard 1's snapshot body.
        let mut snap1_bytes = fs::read(&snap1_path).unwrap();
        let last = snap1_bytes.len() - 6;
        snap1_bytes[last] ^= 0xFF;
        fs::write(&snap1_path, &snap1_bytes).unwrap();

        let err = rotate_data_dir(dir.path(), &old, &new).unwrap_err();
        assert!(matches!(err, RotationError::Snapshot { .. }), "{err:?}");

        // Two-phase guarantee: shard 0 must be completely untouched and no tmp files left.
        assert_eq!(fs::read(&snap0_path).unwrap(), snap0_before);
        assert_eq!(fs::read(&snap1_path).unwrap(), snap1_bytes);
        assert!(!has_rotate_tmp_files(dir.path()));

        // Shard 0 still recovers under old_key.
        let mut target = Recorded::default();
        recovery::recover_shard_encrypted(dir.path(), 0, &old, &mut target).unwrap();
        assert_eq!(target.restored.len(), 1);
    }

    #[test]
    fn rejects_identical_old_and_new_keys() {
        let dir = tempfile::tempdir().unwrap();
        let key = old_key();
        let same = EncryptionKey::from_bytes([0x11; 32]);

        let err = rotate_data_dir(dir.path(), &key, &same).unwrap_err();
        assert!(matches!(err, RotationError::SameKey), "{err:?}");
    }

    #[test]
    fn rejects_plaintext_files_without_modifying_anything() {
        let dir = tempfile::tempdir().unwrap();
        let old = old_key();
        let new = new_key();

        // Shard 0 is encrypted; shard 1 is plaintext.
        write_encrypted_snapshot(dir.path(), 0, &old, &[]);
        let plain_aof = aof::aof_path(dir.path(), 1);
        {
            let mut writer = AofWriter::open(&plain_aof).unwrap();
            writer
                .write_record(&AofRecord::Del {
                    key: "plain".into(),
                })
                .unwrap();
            writer.sync().unwrap();
        }

        let snap0_path = snapshot::snapshot_path(dir.path(), 0);
        let snap0_before = fs::read(&snap0_path).unwrap();
        let plain_before = fs::read(&plain_aof).unwrap();

        let err = rotate_data_dir(dir.path(), &old, &new).unwrap_err();
        assert!(
            matches!(err, RotationError::PlaintextFile { ref path } if path == &plain_aof),
            "expected PlaintextFile, got {err:?}"
        );
        assert_eq!(fs::read(&snap0_path).unwrap(), snap0_before);
        assert_eq!(fs::read(&plain_aof).unwrap(), plain_before);
        assert!(!has_rotate_tmp_files(dir.path()));
    }

    #[test]
    fn empty_data_dir_succeeds_with_zero_rotated() {
        let dir = tempfile::tempdir().unwrap();
        let report = rotate_data_dir(dir.path(), &old_key(), &new_key()).unwrap();
        assert_eq!(report, RotationReport::default());
        assert!(!has_rotate_tmp_files(dir.path()));
    }

    #[test]
    fn catches_manifest_mismatch_and_partial_shard_set() {
        let dir = tempfile::tempdir().unwrap();
        let old = old_key();
        let new = new_key();

        // Manifest declares 3 shards, but only shard 0 exists (partial shard set).
        manifest::check_shard_count(dir.path(), 3).unwrap();
        write_encrypted_snapshot(dir.path(), 0, &old, &[]);
        let err = rotate_data_dir(dir.path(), &old, &new).unwrap_err();
        assert!(matches!(err, RotationError::Manifest { .. }), "{err:?}");

        // Add shards 1, 2, and an out-of-range shard 3 (mismatched shard count).
        write_encrypted_snapshot(dir.path(), 1, &old, &[]);
        write_encrypted_snapshot(dir.path(), 2, &old, &[]);
        write_encrypted_snapshot(dir.path(), 3, &old, &[]);
        let err = rotate_data_dir(dir.path(), &old, &new).unwrap_err();
        assert!(matches!(err, RotationError::Manifest { .. }), "{err:?}");
    }

    #[test]
    fn handles_empty_aof_and_torn_aof_tail_safely() {
        let dir = tempfile::tempdir().unwrap();
        let old = old_key();
        let new = new_key();

        // Shard 0: 0-byte empty AOF.
        fs::write(aof::aof_path(dir.path(), 0), b"").unwrap();

        // Shard 1: valid encrypted record followed by a torn partial frame.
        write_encrypted_v7_aof(
            dir.path(),
            1,
            &old,
            &[AofRecord::Set {
                key: "kept".into(),
                value: Bytes::from("ok"),
                expire_ms: -1,
            }],
        );
        let aof1_path = aof::aof_path(dir.path(), 1);
        fs::OpenOptions::new()
            .append(true)
            .open(&aof1_path)
            .unwrap()
            .write_all(&[0x10, 0x00, 0x00])
            .unwrap();

        let report = rotate_data_dir(dir.path(), &old, &new).unwrap();
        assert_eq!(report.aofs_rotated, 2);
        assert_eq!(report.records_rotated, 1);

        let mut target1 = Recorded::default();
        let res1 = recovery::recover_shard_encrypted(dir.path(), 1, &new, &mut target1).unwrap();
        assert!(res1.replayed_aof);
        assert_eq!(target1.applied.len(), 1);
    }

    #[test]
    fn rejects_malformed_shard_filenames() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("shard-00.snap"), b"junk").unwrap();
        let err = rotate_data_dir(dir.path(), &old_key(), &new_key()).unwrap_err();
        assert!(
            matches!(err, RotationError::InvalidFileName { .. }),
            "{err:?}"
        );
    }

    #[test]
    fn corrupt_aof_aborts_phase1_leaving_earlier_snapshots_and_aofs_untouched() {
        let dir = tempfile::tempdir().unwrap();
        let old = old_key();
        let new = new_key();

        let snap0_id = write_encrypted_snapshot(
            dir.path(),
            0,
            &old,
            &[SnapEntry {
                key: "s0".into(),
                value: SnapValue::String(Bytes::from("v0")),
                expires_at_ms: 0,
            }],
        );
        write_encrypted_v7_aof(
            dir.path(),
            0,
            &old,
            &[
                AofRecord::Checkpoint {
                    snapshot_id: snap0_id,
                },
                AofRecord::Set {
                    key: "a0".into(),
                    value: Bytes::from("ok"),
                    expire_ms: -1,
                },
            ],
        );
        write_encrypted_v7_aof(
            dir.path(),
            1,
            &old,
            &[AofRecord::Set {
                key: "a1".into(),
                value: Bytes::from("corrupt_me"),
                expire_ms: -1,
            }],
        );

        let snap0_path = snapshot::snapshot_path(dir.path(), 0);
        let aof0_path = aof::aof_path(dir.path(), 0);
        let aof1_path = aof::aof_path(dir.path(), 1);
        let snap0_before = fs::read(&snap0_path).unwrap();
        let aof0_before = fs::read(&aof0_path).unwrap();

        // Corrupt a byte inside shard 1's AOF record.
        let mut aof1_bytes = fs::read(&aof1_path).unwrap();
        let idx = aof1_bytes.len() - 6;
        aof1_bytes[idx] ^= 0xFF;
        fs::write(&aof1_path, &aof1_bytes).unwrap();

        let err = rotate_data_dir(dir.path(), &old, &new).unwrap_err();
        assert!(matches!(err, RotationError::Aof { .. }), "{err:?}");

        // Everything from earlier in Phase 1 must remain byte-identical and clean.
        assert_eq!(fs::read(&snap0_path).unwrap(), snap0_before);
        assert_eq!(fs::read(&aof0_path).unwrap(), aof0_before);
        assert_eq!(fs::read(&aof1_path).unwrap(), aof1_bytes);
        assert!(!has_rotate_tmp_files(dir.path()));
    }

    #[test]
    fn refuses_torn_aof_with_zero_authenticated_records() {
        let dir = tempfile::tempdir().unwrap();
        let old = old_key();
        let new = new_key();

        // Valid encrypted v7 header with 0 records, followed by partial torn bytes.
        write_encrypted_v7_aof(dir.path(), 0, &old, &[]);
        let aof0_path = aof::aof_path(dir.path(), 0);
        fs::OpenOptions::new()
            .append(true)
            .open(&aof0_path)
            .unwrap()
            .write_all(&[0x10, 0x00, 0x00])
            .unwrap();
        let before = fs::read(&aof0_path).unwrap();

        let err = rotate_data_dir(dir.path(), &old, &new).unwrap_err();
        assert!(
            matches!(
                err,
                RotationError::Aof {
                    source: FormatError::UnexpectedEof,
                    ..
                }
            ),
            "expected UnexpectedEof, got {err:?}"
        );
        assert_eq!(fs::read(&aof0_path).unwrap(), before);
        assert!(!has_rotate_tmp_files(dir.path()));
    }

    #[test]
    fn rotates_empty_snapshot_and_header_only_aof_with_fresh_salts() {
        let dir = tempfile::tempdir().unwrap();
        let old = old_key();
        let new = new_key();

        let empty_snap_id = write_encrypted_snapshot(dir.path(), 0, &old, &[]);
        write_encrypted_v7_aof(dir.path(), 0, &old, &[]);

        let snap_path = snapshot::snapshot_path(dir.path(), 0);
        let aof_path = aof::aof_path(dir.path(), 0);
        let snap_before = fs::read(&snap_path).unwrap();
        let aof_before = fs::read(&aof_path).unwrap();

        let report = rotate_data_dir(dir.path(), &old, &new).unwrap();
        assert_eq!(
            report,
            RotationReport {
                snapshots_rotated: 1,
                aofs_rotated: 1,
                entries_rotated: 0,
                records_rotated: 0,
            }
        );

        let snap_after = fs::read(&snap_path).unwrap();
        let aof_after = fs::read(&aof_path).unwrap();
        // Fresh random salts must differ from the original headers.
        assert_ne!(
            &snap_before[frame::HEADER_LEN..frame::ENCRYPTED_HEADER_LEN],
            &snap_after[frame::HEADER_LEN..frame::ENCRYPTED_HEADER_LEN]
        );
        assert_ne!(
            &aof_before[frame::HEADER_LEN + 2..frame::SHARD_BOUND_ENCRYPTED_HEADER_LEN],
            &aof_after[frame::HEADER_LEN + 2..frame::SHARD_BOUND_ENCRYPTED_HEADER_LEN]
        );

        let reader = SnapshotReader::open_encrypted(&snap_path, &new).unwrap();
        assert_eq!(reader.verify_footer().unwrap(), empty_snap_id);
        assert!(SnapshotReader::open_encrypted(&snap_path, &old)
            .unwrap()
            .verify_footer()
            .is_err());
    }

    #[test]
    fn rejects_swapped_shard_files() {
        let dir = tempfile::tempdir().unwrap();
        let old = old_key();
        let new = new_key();

        write_encrypted_snapshot(dir.path(), 0, &old, &[]);
        fs::copy(
            snapshot::snapshot_path(dir.path(), 0),
            snapshot::snapshot_path(dir.path(), 1),
        )
        .unwrap();

        let err = rotate_data_dir(dir.path(), &old, &new).unwrap_err();
        assert!(
            matches!(
                err,
                RotationError::Snapshot {
                    source: FormatError::InvalidData(_),
                    ..
                }
            ),
            "expected shard mismatch error, got {err:?}"
        );
        assert!(!has_rotate_tmp_files(dir.path()));
    }

    #[test]
    fn mid_phase2_rename_failure_preserves_staged_files_blocks_startup_and_resumes_idempotently() {
        let dir = tempfile::tempdir().unwrap();
        let old = old_key();
        let new = new_key();
        let wrong_new = EncryptionKey::from_bytes([0x99; 32]);
        manifest::check_shard_count(dir.path(), 2).unwrap();

        let snap0_id = write_encrypted_snapshot(
            dir.path(),
            0,
            &old,
            &[SnapEntry {
                key: "k0".into(),
                value: SnapValue::String(Bytes::from("v0")),
                expires_at_ms: 0,
            }],
        );
        let snap1_id = write_encrypted_snapshot(
            dir.path(),
            1,
            &old,
            &[SnapEntry {
                key: "k1".into(),
                value: SnapValue::String(Bytes::from("v1")),
                expires_at_ms: 0,
            }],
        );
        write_encrypted_v7_aof(
            dir.path(),
            0,
            &old,
            &[
                AofRecord::Checkpoint {
                    snapshot_id: snap0_id,
                },
                AofRecord::Set {
                    key: "after0".into(),
                    value: Bytes::from("ok0"),
                    expire_ms: -1,
                },
            ],
        );
        write_encrypted_v7_aof(
            dir.path(),
            1,
            &old,
            &[
                AofRecord::Checkpoint {
                    snapshot_id: snap1_id,
                },
                AofRecord::Set {
                    key: "after1".into(),
                    value: Bytes::from("ok1"),
                    expire_ms: -1,
                },
            ],
        );

        // Inject a failure on the 2nd rename (k = 1) after shard-0.snap (k = 0)
        // has already been atomically swapped.
        let mut rename_calls = 0usize;
        let err = rotate_data_dir_with_renamer(dir.path(), &old, &new, |from, to| {
            let idx = rename_calls;
            rename_calls += 1;
            if idx == 1 {
                return Err(io::Error::other("simulated mid-swap disk error"));
            }
            fs::rename(from, to)
        })
        .unwrap_err();
        assert!(matches!(err, RotationError::Swap { .. }), "{err:?}");

        // Commit journal MUST exist, shard-0.snap was swapped, and StageGuard
        // MUST NOT have deleted the remaining verified *.rotate.tmp files!
        let journal_path = dir.path().join(ROTATE_JOURNAL_FILE);
        assert!(journal_path.exists(), "commit journal must remain on disk");
        assert!(!rotate_tmp_path(&snapshot::snapshot_path(dir.path(), 0)).exists());
        assert!(rotate_tmp_path(&snapshot::snapshot_path(dir.path(), 1)).exists());
        assert!(rotate_tmp_path(&aof::aof_path(dir.path(), 0)).exists());
        assert!(rotate_tmp_path(&aof::aof_path(dir.path(), 1)).exists());

        // Normal server startup / recovery MUST refuse to open data_dir while
        // the commit journal exists.
        let mut rec = Recorded::default();
        let rec_err = recovery::recover_shard_encrypted(dir.path(), 0, &new, &mut rec).unwrap_err();
        assert!(matches!(
            rec_err,
            recovery::RecoveryError::InterruptedKeyRotation { .. }
        ));
        assert!(rec_err.to_string().contains("--rotate-key"), "{rec_err}");

        let man_err = manifest::check_shard_count(dir.path(), 2).unwrap_err();
        assert!(matches!(
            man_err,
            manifest::ManifestError::InterruptedKeyRotation { .. }
        ));

        // Attempting to resume with the WRONG new key must fail without
        // deleting the journal or any staged files.
        let wrong_err = rotate_data_dir(dir.path(), &old, &wrong_new).unwrap_err();
        assert!(
            matches!(
                wrong_err,
                RotationError::Snapshot {
                    source: FormatError::DecryptionFailed,
                    ..
                }
            ),
            "expected DecryptionFailed with wrong new_key, got {wrong_err:?}"
        );
        assert!(journal_path.exists());
        assert!(rotate_tmp_path(&snapshot::snapshot_path(dir.path(), 1)).exists());

        // Resuming with the right keys completes all remaining swaps idempotently
        // and removes the commit journal and all *.rotate.tmp files.
        let report = rotate_data_dir(dir.path(), &old, &new).unwrap();
        assert_eq!(
            report,
            RotationReport {
                snapshots_rotated: 2,
                aofs_rotated: 2,
                entries_rotated: 2,
                records_rotated: 4,
            }
        );
        assert!(!journal_path.exists());
        assert!(!has_rotate_tmp_files(dir.path()));

        // Both shards now recover cleanly under new_key (and fail under old_key).
        manifest::check_shard_count(dir.path(), 2).unwrap();
        let mut target0 = Recorded::default();
        let res0 = recovery::recover_shard_encrypted(dir.path(), 0, &new, &mut target0).unwrap();
        assert!(res0.loaded_snapshot && res0.replayed_aof && !res0.stale_aof);
        assert_eq!(target0.restored.len(), 1);
        assert_eq!(target0.applied.len(), 1);

        let mut target1 = Recorded::default();
        let res1 = recovery::recover_shard_encrypted(dir.path(), 1, &new, &mut target1).unwrap();
        assert!(res1.loaded_snapshot && res1.replayed_aof && !res1.stale_aof);
        assert_eq!(target1.restored.len(), 1);
        assert_eq!(target1.applied.len(), 1);

        let mut old_target = Recorded::default();
        assert!(recovery::recover_shard_encrypted(dir.path(), 0, &old, &mut old_target).is_err());
        assert!(recovery::recover_shard_encrypted(dir.path(), 1, &old, &mut old_target).is_err());
    }

    #[test]
    fn resume_after_all_renames_succeeded_before_journal_removal() {
        let dir = tempfile::tempdir().unwrap();
        let old = old_key();
        let new = new_key();
        manifest::check_shard_count(dir.path(), 1).unwrap();

        let snap0_id = write_encrypted_snapshot(
            dir.path(),
            0,
            &old,
            &[SnapEntry {
                key: "only".into(),
                value: SnapValue::String(Bytes::from("val")),
                expires_at_ms: 0,
            }],
        );
        write_encrypted_v7_aof(
            dir.path(),
            0,
            &old,
            &[AofRecord::Checkpoint {
                snapshot_id: snap0_id,
            }],
        );

        // Complete a normal rotation, then recreate the matching commit journal
        // to simulate a crash between the final rename and journal deletion.
        let report1 = rotate_data_dir(dir.path(), &old, &new).unwrap();
        let journal_path = dir.path().join(ROTATE_JOURNAL_FILE);
        write_commit_journal(
            dir.path(),
            &journal_path,
            &[
                JournalEntry {
                    shard_id: 0,
                    tmp_name: format!("shard-0.snap{ROTATE_TMP_SUFFIX}"),
                    target_name: "shard-0.snap".into(),
                    kind: JournalEntryKind::Snapshot {
                        entry_count: 1,
                        snapshot_id: snap0_id,
                    },
                },
                JournalEntry {
                    shard_id: 0,
                    tmp_name: format!("shard-0.aof{ROTATE_TMP_SUFFIX}"),
                    target_name: "shard-0.aof".into(),
                    kind: JournalEntryKind::Aof { record_count: 1 },
                },
            ],
        )
        .unwrap();

        let report2 = rotate_data_dir(dir.path(), &old, &new).unwrap();
        assert_eq!(report2, report1);
        assert!(!journal_path.exists());

        let mut target = Recorded::default();
        let res = recovery::recover_shard_encrypted(dir.path(), 0, &new, &mut target).unwrap();
        assert!(res.loaded_snapshot && !res.stale_aof);
        assert_eq!(target.restored.len(), 1);
    }

    #[test]
    fn corrupt_or_tampered_commit_journal_is_rejected_without_touching_files() {
        let dir = tempfile::tempdir().unwrap();
        let old = old_key();
        let new = new_key();
        write_encrypted_snapshot(dir.path(), 0, &old, &[]);
        let snap_path = snapshot::snapshot_path(dir.path(), 0);
        let snap_before = fs::read(&snap_path).unwrap();

        let journal_path = dir.path().join(ROTATE_JOURNAL_FILE);
        for bad_contents in [
            "garbage\n",
            "EMBER-ROTATE-JOURNAL-V1\nsnap 0 shard-0.snap.rotate.tmp shard-0.snap 0 1\ncrc32=00000000\n",
            &{
                let body = "EMBER-ROTATE-JOURNAL-V1\nsnap 0 ../evil.tmp ../evil 0 1\n";
                format!("{body}crc32={:08x}\n", format::crc32(body.as_bytes()))
            },
        ] {
            fs::write(&journal_path, bad_contents).unwrap();
            let err = rotate_data_dir(dir.path(), &old, &new).unwrap_err();
            assert!(
                matches!(err, RotationError::Journal { .. }),
                "expected Journal error for {bad_contents:?}, got {err:?}"
            );
            assert_eq!(fs::read(&snap_path).unwrap(), snap_before);
            assert!(journal_path.exists());
        }
    }

    #[cfg(unix)]
    #[test]
    fn rejects_symlinked_persistence_files_data_dir_and_resume_paths() {
        use std::os::unix::fs::symlink;

        let old = old_key();
        let new = new_key();

        // 1. Symlinked shard-0.snap in data_dir is rejected without modifying target.
        {
            let dir = tempfile::tempdir().unwrap();
            let outside = tempfile::tempdir().unwrap();
            write_encrypted_snapshot(outside.path(), 0, &old, &[]);
            let external_snap = snapshot::snapshot_path(outside.path(), 0);
            let external_before = fs::read(&external_snap).unwrap();
            symlink(&external_snap, snapshot::snapshot_path(dir.path(), 0)).unwrap();

            let err = rotate_data_dir(dir.path(), &old, &new).unwrap_err();
            assert!(
                matches!(err, RotationError::InvalidFileName { ref reason, .. } if reason.contains("symbolic link")),
                "expected symlink rejection for snapshot, got {err:?}"
            );
            assert_eq!(fs::read(&external_snap).unwrap(), external_before);
        }

        // 2. Symlinked shard-0.aof in data_dir is rejected without modifying target.
        {
            let dir = tempfile::tempdir().unwrap();
            let outside = tempfile::tempdir().unwrap();
            write_encrypted_v7_aof(outside.path(), 0, &old, &[]);
            let external_aof = aof::aof_path(outside.path(), 0);
            let external_before = fs::read(&external_aof).unwrap();
            symlink(&external_aof, aof::aof_path(dir.path(), 0)).unwrap();

            let err = rotate_data_dir(dir.path(), &old, &new).unwrap_err();
            assert!(
                matches!(err, RotationError::InvalidFileName { ref reason, .. } if reason.contains("symbolic link")),
                "expected symlink rejection for aof, got {err:?}"
            );
            assert_eq!(fs::read(&external_aof).unwrap(), external_before);
        }

        // 3. Symlinked data_dir itself is rejected.
        {
            let parent = tempfile::tempdir().unwrap();
            let real_dir = parent.path().join("real");
            let link_dir = parent.path().join("link");
            fs::create_dir(&real_dir).unwrap();
            symlink(&real_dir, &link_dir).unwrap();

            let err = rotate_data_dir(&link_dir, &old, &new).unwrap_err();
            assert!(matches!(err, RotationError::DataDir { .. }), "{err:?}");
        }

        // 4. Symlinked commit journal and symlinked staged `.rotate.tmp` during
        //    resume are rejected without modifying files.
        {
            let dir = tempfile::tempdir().unwrap();
            let outside = tempfile::tempdir().unwrap();
            let fake_journal = outside.path().join("journal");
            fs::write(&fake_journal, "garbage\n").unwrap();
            symlink(&fake_journal, dir.path().join(ROTATE_JOURNAL_FILE)).unwrap();

            let err = rotate_data_dir(dir.path(), &old, &new).unwrap_err();
            assert!(
                matches!(err, RotationError::Journal { ref reason, .. } if reason.contains("symbolic link")),
                "expected symlink journal rejection, got {err:?}"
            );
        }

        {
            let dir = tempfile::tempdir().unwrap();
            let outside = tempfile::tempdir().unwrap();
            let snap_id = write_encrypted_snapshot(outside.path(), 0, &new, &[]);
            let external_snap = snapshot::snapshot_path(outside.path(), 0);

            write_encrypted_snapshot(dir.path(), 0, &old, &[]);
            let tmp_path = rotate_tmp_path(&snapshot::snapshot_path(dir.path(), 0));
            symlink(&external_snap, &tmp_path).unwrap();

            let journal_path = dir.path().join(ROTATE_JOURNAL_FILE);
            write_commit_journal(
                dir.path(),
                &journal_path,
                &[JournalEntry {
                    shard_id: 0,
                    tmp_name: format!("shard-0.snap{ROTATE_TMP_SUFFIX}"),
                    target_name: "shard-0.snap".into(),
                    kind: JournalEntryKind::Snapshot {
                        entry_count: 0,
                        snapshot_id: snap_id,
                    },
                }],
            )
            .unwrap();

            let err = rotate_data_dir(dir.path(), &old, &new).unwrap_err();
            assert!(
                matches!(err, RotationError::Journal { ref reason, .. } if reason.contains("symbolic link")),
                "expected symlink staged tmp rejection, got {err:?}"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn rotate_tmp_replaces_preexisting_0644_file_and_symlink_with_0600_regular_file() {
        use std::os::unix::fs::{symlink, PermissionsExt};

        let dir = tempfile::tempdir().unwrap();
        let old = old_key();
        let new = new_key();

        let snap_id = write_encrypted_snapshot(
            dir.path(),
            0,
            &old,
            &[SnapEntry {
                key: "k".into(),
                value: SnapValue::String(Bytes::from("v")),
                expires_at_ms: 0,
            }],
        );
        write_encrypted_v7_aof(
            dir.path(),
            0,
            &old,
            &[AofRecord::Checkpoint {
                snapshot_id: snap_id,
            }],
        );

        let snap_path = snapshot::snapshot_path(dir.path(), 0);
        let aof_path = aof::aof_path(dir.path(), 0);
        let snap_tmp = rotate_tmp_path(&snap_path);
        let aof_tmp = rotate_tmp_path(&aof_path);

        // Pre-existing 0o644 `.rotate.tmp` for snapshot and pre-existing symlink
        // `.rotate.tmp` for AOF pointing at an outside victim file.
        fs::write(&snap_tmp, b"world-readable-stale").unwrap();
        fs::set_permissions(&snap_tmp, fs::Permissions::from_mode(0o644)).unwrap();

        let victim = dir.path().join("victim.txt");
        fs::write(&victim, b"preserve-me").unwrap();
        symlink(&victim, &aof_tmp).unwrap();

        let report = rotate_data_dir(dir.path(), &old, &new).unwrap();
        assert_eq!(report.snapshots_rotated, 1);
        assert_eq!(report.aofs_rotated, 1);

        // Victim file untouched; rotated snapshot and AOF are 0o600 regular files.
        assert_eq!(fs::read(&victim).unwrap(), b"preserve-me");
        let snap_meta = fs::symlink_metadata(&snap_path).unwrap();
        assert!(snap_meta.is_file() && !snap_meta.file_type().is_symlink());
        assert_eq!(snap_meta.permissions().mode() & 0o777, 0o600);

        let aof_meta = fs::symlink_metadata(&aof_path).unwrap();
        assert!(aof_meta.is_file() && !aof_meta.file_type().is_symlink());
        assert_eq!(aof_meta.permissions().mode() & 0o777, 0o600);
    }
}
