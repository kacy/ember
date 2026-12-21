//! Offline encryption key rotation for persistence data directories.
//!
//! Rotates all encrypted snapshot (`shard-{id}.snap`) and AOF (`shard-{id}.aof`)
//! files in a data directory from an old master key to a new master key using a
//! two-phase protocol:
//!
//! 1. **Stage & verify:** Every file is decrypted and fully validated under
//!    `old_key`, re-encrypted with a fresh random salt under `new_key` into a
//!    sibling `*.rotate.tmp` file (preserving each snapshot's `snapshot_id` and
//!    upgrading legacy v6 encrypted AOFs to v7 shard-bound AOFs), fsynced, and
//!    read back end-to-end under `new_key` to confirm decryptability and
//!    entry/record count parity. Any failure in Phase 1 deletes all staged
//!    `*.rotate.tmp` files and leaves the live files untouched.
//! 2. **Atomic swap:** Every verified `*.rotate.tmp` file is atomically renamed
//!    over its live target and the data directory is fsynced.

use std::collections::BTreeSet;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};

use aes_gcm::aead::rand_core::RngCore;
use aes_gcm::aead::OsRng;
use tracing::warn;
use zeroize::{Zeroize, Zeroizing};

use crate::aof::AofRecord;
use crate::encryption::{EncryptionKey, NONCE_SIZE, SALT_SIZE, TAG_SIZE};
use crate::format::{self, FormatError};
use crate::frame::{self, Frame};
use crate::snapshot::SnapshotReader;

/// Snapshot trailer length with explicit 64-bit `snapshot_id`:
/// `[entry_count: 4B][crc32: 4B][shard_id: 2B][snapshot_id: 8B]`.
const SNAP_TRAILER_LEN: usize = 18;

/// Legacy v6 snapshot trailer length without explicit `snapshot_id`:
/// `[entry_count: 4B][crc32: 4B][shard_id: 2B]`.
const SNAP_LEGACY_TRAILER_LEN: usize = 10;

/// Suffix appended to staged temporary files during Phase 1.
const ROTATE_TMP_SUFFIX: &str = ".rotate.tmp";

/// Filename of the shard-count manifest written by [`crate::manifest`].
const MANIFEST_FILE: &str = "shards";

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
/// to `new_key` using a crash-safe two-phase commit.
///
/// The caller must ensure no `ember-server` instance holds `data_dir` open
/// while rotation runs.
///
/// # Phase 1 (Stage & Verify)
/// Every discovered `shard-*.snap` and `shard-*.aof` is decrypted and verified
/// with `old_key`, written to a sibling `*.rotate.tmp` file with a fresh random
/// salt under `new_key`, fsynced, and read back end-to-end under `new_key`.
/// Snapshot `snapshot_id`s are preserved verbatim so AOF `Checkpoint` records
/// remain valid; legacy v6 encrypted AOFs are upgraded to v7 shard-bound AOFs.
/// Any error removes all `*.rotate.tmp` files and leaves `data_dir` untouched.
///
/// # Phase 2 (Atomic Swap)
/// Every verified `*.rotate.tmp` file is atomically renamed over its live
/// target and `data_dir` is fsynced on Unix.
pub fn rotate_data_dir(
    data_dir: &Path,
    old_key: &EncryptionKey,
    new_key: &EncryptionKey,
) -> Result<RotationReport, RotationError> {
    if keys_equal(old_key, new_key) {
        return Err(RotationError::SameKey);
    }

    let discovered = discover_files(data_dir)?;
    let mut report = RotationReport::default();

    let total_files = discovered.snapshots.len() + discovered.aofs.len();
    if total_files == 0 {
        return Ok(report);
    }

    let mut guard = StageGuard::new();
    let mut swaps: Vec<(PathBuf, PathBuf)> = Vec::with_capacity(total_files);

    // Phase 1: stage and read-back verify every snapshot and AOF before any rename.
    for (shard_id, snap_path) in &discovered.snapshots {
        let tmp_path = rotate_tmp_path(snap_path);
        guard.track(tmp_path.clone());
        let entries = stage_and_verify_snapshot(snap_path, &tmp_path, *shard_id, old_key, new_key)?;
        report.snapshots_rotated += 1;
        report.entries_rotated += entries;
        swaps.push((tmp_path, snap_path.clone()));
    }

    for (shard_id, aof_path) in &discovered.aofs {
        let tmp_path = rotate_tmp_path(aof_path);
        guard.track(tmp_path.clone());
        let records = stage_and_verify_aof(aof_path, &tmp_path, *shard_id, old_key, new_key)?;
        report.aofs_rotated += 1;
        report.records_rotated += records;
        swaps.push((tmp_path, aof_path.clone()));
    }

    // Phase 2: atomically swap every verified staged file over its live target.
    for (tmp_path, target_path) in &swaps {
        fs::rename(tmp_path, target_path).map_err(|source| RotationError::Swap {
            path: target_path.clone(),
            source,
        })?;
    }

    // All staged files have replaced their targets; disarm cleanup before directory sync.
    guard.disarm();
    sync_dir(data_dir)?;

    Ok(report)
}

/// Checks whether two master keys are equal in constant time without exposing
/// raw master key bytes outside [`crate::encryption`].
///
/// Derives a file cipher from each key using a fresh random salt and tests two
/// independent AES-256-GCM authenticated probes; `aes-gcm` compares 128-bit
/// authentication tags in constant time via `subtle::ConstantTimeEq`.
fn keys_equal(old_key: &EncryptionKey, new_key: &EncryptionKey) -> bool {
    let mut salt = [0u8; SALT_SIZE];
    OsRng.fill_bytes(&mut salt);
    let domain = b"ember-rotate-key-eq-v1";
    let old_cipher = old_key.file_cipher(&salt, domain);
    let new_cipher = new_key.file_cipher(&salt, domain);

    let mut probe = Zeroizing::new(Vec::with_capacity(NONCE_SIZE + TAG_SIZE));
    for pos in 0..2u64 {
        probe.zeroize();
        probe.clear();
        if old_cipher.encrypt_into(pos, b"", &mut probe).is_err() {
            return false;
        }
        if new_cipher.decrypt_in_place(pos, &mut probe).is_err() {
            return false;
        }
    }
    true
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
    let meta = fs::metadata(data_dir).map_err(|source| RotationError::DataDir {
        path: data_dir.to_path_buf(),
        source,
    })?;
    if !meta.is_dir() {
        return Err(RotationError::DataDir {
            path: data_dir.to_path_buf(),
            source: io::Error::new(io::ErrorKind::NotADirectory, "path is not a directory"),
        });
    }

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

        let file_meta = fs::metadata(&path).map_err(|source| RotationError::DataDir {
            path: path.clone(),
            source,
        })?;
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

/// Zeroizes and clears `buf` so decrypted plaintext does not linger in memory.
fn zeroize_and_clear(buf: &mut Vec<u8>) {
    buf.zeroize();
    buf.clear();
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
) -> Result<u64, RotationError> {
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

    Ok(u64::from(entry_count))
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

    let tmp_file = format::open_private_file(
        tmp_path,
        OpenOptions::new().write(true).create(true).truncate(true),
    )?;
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
        zeroize_and_clear(&mut read_buf);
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
                zeroize_and_clear(&mut read_buf);
                res?;
            }
        }
    }

    // Read and authenticate the old trailer frame.
    zeroize_and_clear(&mut read_buf);
    let (Frame::Body, _) = frame::read_frame(&mut reader, &mut read_buf)? else {
        return Err(FormatError::UnexpectedEof);
    };
    let trailer_res = (|| -> Result<u64, FormatError> {
        let fields = old_codec.open(&mut read_buf)?;
        let has_id = match fields.len() {
            SNAP_TRAILER_LEN => true,
            SNAP_LEGACY_TRAILER_LEN => false,
            _ => {
                return Err(FormatError::InvalidData(
                    "snapshot trailer has the wrong length".into(),
                ));
            }
        };
        let mut r = fields;
        let stored_count = format::read_u32(&mut r)?;
        let stored_crc = format::read_u32(&mut r)?;
        if format::read_u16(&mut r)? != expected_shard_id {
            return Err(FormatError::InvalidData(
                "snapshot header and trailer name different shards".into(),
            ));
        }
        let snapshot_id = if has_id {
            let id = format::read_u64(&mut r)?;
            if id == 0 {
                return Err(FormatError::InvalidData(
                    "snapshot trailer has zero snapshot_id".into(),
                ));
            }
            id
        } else {
            u64::from(stored_crc)
        };
        if stored_count != entry_count {
            return Err(FormatError::InvalidData(format!(
                "snapshot holds {entry_count} entries but its trailer says {stored_count}"
            )));
        }
        format::verify_crc32_values(old_hasher.finalize(), stored_crc)?;
        Ok(snapshot_id)
    })();
    zeroize_and_clear(&mut read_buf);
    let snapshot_id = trailer_res?;

    // Reject trailing data after the trailer frame.
    let (after_trailer, _) = frame::read_frame(&mut reader, &mut read_buf)?;
    zeroize_and_clear(&mut read_buf);
    if after_trailer != Frame::End {
        return Err(FormatError::InvalidData(
            "snapshot contains trailing data after trailer".into(),
        ));
    }

    // Write empty sentinel frame followed by the new sealed trailer preserving `snapshot_id`.
    let new_crc = new_hasher.finalize();
    frame::write_frame_to(&mut writer, &[])?;
    if snapshot_id != 0 {
        let mut fields = Zeroizing::new([0u8; SNAP_TRAILER_LEN]);
        fields[..4].copy_from_slice(&entry_count.to_le_bytes());
        fields[4..8].copy_from_slice(&new_crc.to_le_bytes());
        fields[8..10].copy_from_slice(&expected_shard_id.to_le_bytes());
        fields[10..18].copy_from_slice(&snapshot_id.to_le_bytes());
        let trailer = new_codec.seal_with_scratch(&*fields, &mut sealed_buf)?;
        frame::write_frame_to(&mut writer, trailer)?;
    } else if entry_count == 0 && new_crc == 0 {
        // Legacy empty snapshot whose widened CRC snapshot_id was 0.
        let mut fields = Zeroizing::new([0u8; SNAP_LEGACY_TRAILER_LEN]);
        fields[..4].copy_from_slice(&entry_count.to_le_bytes());
        fields[4..8].copy_from_slice(&new_crc.to_le_bytes());
        fields[8..10].copy_from_slice(&expected_shard_id.to_le_bytes());
        let trailer = new_codec.seal_with_scratch(&*fields, &mut sealed_buf)?;
        frame::write_frame_to(&mut writer, trailer)?;
    } else {
        return Err(FormatError::InvalidData(
            "legacy snapshot with zero CRC cannot preserve snapshot_id across rotation".into(),
        ));
    }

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
    let mut reader = SnapshotReader::open_encrypted(tmp_path, new_key).map_err(|source| {
        RotationError::Snapshot {
            path: src_path.to_path_buf(),
            source,
        }
    })?;

    if reader.shard_id != expected_shard_id {
        return Err(RotationError::VerificationFailed {
            path: src_path.to_path_buf(),
            reason: format!(
                "staged snapshot shard_id {} != expected {expected_shard_id}",
                reader.shard_id
            ),
        });
    }

    let mut verified_entries: u32 = 0;
    while reader
        .read_entry()
        .map_err(|source| RotationError::Snapshot {
            path: src_path.to_path_buf(),
            source,
        })?
        .is_some()
    {
        verified_entries =
            verified_entries
                .checked_add(1)
                .ok_or_else(|| RotationError::VerificationFailed {
                    path: src_path.to_path_buf(),
                    reason: "staged snapshot entry count overflow".into(),
                })?;
    }

    let verified_snapshot_id =
        reader
            .verify_footer()
            .map_err(|source| RotationError::Snapshot {
                path: src_path.to_path_buf(),
                source,
            })?;

    if verified_entries != expected_entries {
        return Err(RotationError::VerificationFailed {
            path: src_path.to_path_buf(),
            reason: format!(
                "staged snapshot holds {verified_entries} entries, expected {expected_entries}"
            ),
        });
    }

    if verified_snapshot_id != expected_snapshot_id {
        return Err(RotationError::VerificationFailed {
            path: src_path.to_path_buf(),
            reason: format!(
                "staged snapshot_id {verified_snapshot_id} != expected {expected_snapshot_id}"
            ),
        });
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

    let tmp_file = format::open_private_file(
        tmp_path,
        OpenOptions::new().write(true).create(true).truncate(true),
    )?;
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
            zeroize_and_clear(&mut read_buf);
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
                    zeroize_and_clear(&mut read_buf);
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
    let file = File::open(tmp_path).map_err(|e| RotationError::Aof {
        path: src_path.to_path_buf(),
        source: FormatError::Io(e),
    })?;
    let mut reader = BufReader::new(file);
    let (mut codec, _, file_shard_id) = frame::read_header_with_shard(
        &mut reader,
        format::AOF_MAGIC,
        Some(new_key),
        Some(expected_shard_id),
    )
    .map_err(|source| RotationError::Aof {
        path: src_path.to_path_buf(),
        source,
    })?;

    if file_shard_id != Some(expected_shard_id) {
        return Err(RotationError::VerificationFailed {
            path: src_path.to_path_buf(),
            reason: format!(
                "staged aof header shard_id {file_shard_id:?} != Some({expected_shard_id})"
            ),
        });
    }

    let mut verified_records: u64 = 0;
    let mut buf = Zeroizing::new(Vec::new());
    loop {
        zeroize_and_clear(&mut buf);
        match frame::read_frame(&mut reader, &mut buf).map_err(|source| RotationError::Aof {
            path: src_path.to_path_buf(),
            source,
        })? {
            (Frame::End, _) => break,
            (Frame::Torn, _) => {
                return Err(RotationError::VerificationFailed {
                    path: src_path.to_path_buf(),
                    reason: "staged aof ended with a torn frame".into(),
                });
            }
            (Frame::Body, _) => {
                let res = codec.open(&mut buf).and_then(AofRecord::from_bytes);
                zeroize_and_clear(&mut buf);
                res.map_err(|source| RotationError::Aof {
                    path: src_path.to_path_buf(),
                    source,
                })?;
                verified_records += 1;
            }
        }
    }

    if verified_records != expected_records {
        return Err(RotationError::VerificationFailed {
            path: src_path.to_path_buf(),
            reason: format!(
                "staged aof holds {verified_records} records, expected {expected_records}"
            ),
        });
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
        OpenOptions::new()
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
        OpenOptions::new()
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
}
