//! Binary format helpers shared across AOF and snapshot files.
//!
//! Provides TLV-style encoding primitives, CRC32 checksums, and magic
//! byte constants. All multi-byte integers are stored in little-endian.
//! The file header and record framing are in [`crate::frame`].

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

use crc32fast::Hasher;
use thiserror::Error;

/// Magic bytes for the AOF file header.
pub(crate) const AOF_MAGIC: &[u8; 4] = b"EAOF";

/// Magic bytes for the snapshot file header.
pub(crate) const SNAP_MAGIC: &[u8; 4] = b"ESNP";

/// Filename of the two-phase commit journal written by offline key rotation
/// (`ember-server --rotate-key`) before swapping staged `*.rotate.tmp` files
/// over live persistence files.
pub const ROTATE_JOURNAL_FILE: &str = ".rotate-commit.journal";

/// Errors that can occur when reading or writing persistence formats.
#[derive(Debug, Error)]
pub enum FormatError {
    /// Input ended before the expected bytes were read.
    #[error("unexpected end of file")]
    UnexpectedEof,

    /// File header did not start with the expected magic bytes.
    #[error("invalid magic bytes")]
    InvalidMagic,

    /// File header declared an unsupported format version.
    #[error("unsupported format version: {0}")]
    UnsupportedVersion(u8),

    /// Stored CRC32 checksum did not match the computed checksum.
    #[error("crc32 mismatch (expected {expected:#010x}, got {actual:#010x})")]
    ChecksumMismatch { expected: u32, actual: u32 },

    /// Encountered an unrecognized record or value type tag.
    #[error("unknown record tag: {0}")]
    UnknownTag(u8),

    /// Decoded data violated a structural or semantic invariant.
    #[error("invalid data: {0}")]
    InvalidData(String),

    /// File is encrypted on disk but no encryption key was supplied.
    #[error("file is encrypted but no encryption key was provided")]
    EncryptionRequired,

    /// File is plaintext on disk but an encryption key was supplied.
    #[error("file is not encrypted but an encryption key was provided")]
    NotEncrypted,

    /// AEAD authentication failed due to a wrong key, tampering, or reordering.
    #[error("decryption failed (wrong key or tampered data)")]
    DecryptionFailed,

    /// Encryption-layer policy or operational error (e.g., frame limit reached).
    #[error("encryption error: {0}")]
    Encryption(String),

    /// Underlying filesystem or stream I/O error.
    #[error("io error: {0}")]
    Io(#[from] io::Error),
}

/// Computes a CRC32 checksum over a byte slice.
pub(crate) fn crc32(data: &[u8]) -> u32 {
    let mut h = Hasher::new();
    h.update(data);
    h.finalize()
}

/// Verifies that `data` matches the expected CRC32 checksum.
pub(crate) fn verify_crc32(data: &[u8], expected: u32) -> Result<(), FormatError> {
    verify_crc32_values(crc32(data), expected)
}

/// Verifies that two CRC32 values match.
pub(crate) fn verify_crc32_values(computed: u32, stored: u32) -> Result<(), FormatError> {
    if computed != stored {
        return Err(FormatError::ChecksumMismatch {
            expected: stored,
            actual: computed,
        });
    }
    Ok(())
}

// Little-endian write helpers.

pub(crate) fn write_u8(w: &mut impl Write, val: u8) -> io::Result<()> {
    w.write_all(&[val])
}

pub(crate) fn write_u16(w: &mut impl Write, val: u16) -> io::Result<()> {
    w.write_all(&val.to_le_bytes())
}

pub(crate) fn write_u32(w: &mut impl Write, val: u32) -> io::Result<()> {
    w.write_all(&val.to_le_bytes())
}

pub(crate) fn write_u64(w: &mut impl Write, val: u64) -> io::Result<()> {
    w.write_all(&val.to_le_bytes())
}

pub(crate) fn write_i64(w: &mut impl Write, val: i64) -> io::Result<()> {
    w.write_all(&val.to_le_bytes())
}

#[cfg(feature = "vector")]
pub(crate) fn write_f32(w: &mut impl Write, val: f32) -> io::Result<()> {
    w.write_all(&val.to_le_bytes())
}

pub(crate) fn write_f64(w: &mut impl Write, val: f64) -> io::Result<()> {
    w.write_all(&val.to_le_bytes())
}

/// Writes a length as `u32`, returning an error if it exceeds `u32::MAX`.
pub(crate) fn write_len(w: &mut impl Write, len: usize) -> io::Result<()> {
    let len = u32::try_from(len).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("length {len} exceeds u32::MAX"),
        )
    })?;
    write_u32(w, len)
}

/// Writes a length-prefixed byte slice: `[len: u32][data]`.
///
/// Returns an error if the data length exceeds `u32::MAX`.
pub(crate) fn write_bytes(w: &mut impl Write, data: &[u8]) -> io::Result<()> {
    write_len(w, data.len())?;
    w.write_all(data)
}

// Little-endian read helpers.

pub(crate) fn read_u8(r: &mut impl Read) -> Result<u8, FormatError> {
    let mut buf = [0u8; 1];
    read_exact(r, &mut buf)?;
    Ok(buf[0])
}

pub(crate) fn read_u16(r: &mut impl Read) -> Result<u16, FormatError> {
    let mut buf = [0u8; 2];
    read_exact(r, &mut buf)?;
    Ok(u16::from_le_bytes(buf))
}

pub(crate) fn read_u32(r: &mut impl Read) -> Result<u32, FormatError> {
    let mut buf = [0u8; 4];
    read_exact(r, &mut buf)?;
    Ok(u32::from_le_bytes(buf))
}

pub(crate) fn read_u64(r: &mut impl Read) -> Result<u64, FormatError> {
    let mut buf = [0u8; 8];
    read_exact(r, &mut buf)?;
    Ok(u64::from_le_bytes(buf))
}

pub(crate) fn read_i64(r: &mut impl Read) -> Result<i64, FormatError> {
    let mut buf = [0u8; 8];
    read_exact(r, &mut buf)?;
    Ok(i64::from_le_bytes(buf))
}

#[cfg(feature = "vector")]
pub(crate) fn read_f32(r: &mut impl Read) -> Result<f32, FormatError> {
    let mut buf = [0u8; 4];
    read_exact(r, &mut buf)?;
    Ok(f32::from_le_bytes(buf))
}

pub(crate) fn read_f64(r: &mut impl Read) -> Result<f64, FormatError> {
    let mut buf = [0u8; 8];
    read_exact(r, &mut buf)?;
    Ok(f64::from_le_bytes(buf))
}

/// Packed dense byte length for a 14-bit precision HyperLogLog
/// (16,384 registers × 6 bits / 8 bits per byte).
pub const HLL_DENSE_SIZE: usize = 12_288;

/// Writes a length-prefixed packed HyperLogLog register payload after
/// validating its exact expected byte length.
pub(crate) fn write_hll_registers(w: &mut impl Write, data: &[u8]) -> Result<(), FormatError> {
    if data.len() != HLL_DENSE_SIZE {
        return Err(FormatError::InvalidData(format!(
            "hyperloglog registers length {} does not equal expected {HLL_DENSE_SIZE}",
            data.len()
        )));
    }
    write_bytes(w, data)?;
    Ok(())
}

/// Reads a length-prefixed packed HyperLogLog register payload (`[len: u32][data]`),
/// validating that the declared length equals [`HLL_DENSE_SIZE`] before allocating.
pub(crate) fn read_hll_registers(r: &mut impl Read) -> Result<Vec<u8>, FormatError> {
    let len = read_u32(r)? as usize;
    if len != HLL_DENSE_SIZE {
        return Err(FormatError::InvalidData(format!(
            "hyperloglog registers length {len} does not equal expected {HLL_DENSE_SIZE}"
        )));
    }
    let mut buf = vec![0u8; HLL_DENSE_SIZE];
    read_exact(r, &mut buf)?;
    Ok(buf)
}

/// Maximum length allocated when reading a length-prefixed field (512 MB).
/// Prevents corrupt or malicious length prefixes from causing unbounded allocations.
pub(crate) const MAX_FIELD_LEN: usize = 512 * 1024 * 1024;

/// Reads a length-prefixed byte vector: `[len: u32][data]`.
///
/// Returns [`FormatError::InvalidData`] if the declared length exceeds [`MAX_FIELD_LEN`].
pub(crate) fn read_bytes(r: &mut impl Read) -> Result<Vec<u8>, FormatError> {
    let len = read_u32(r)? as usize;
    if len > MAX_FIELD_LEN {
        return Err(FormatError::InvalidData(format!(
            "field length {len} exceeds maximum of {MAX_FIELD_LEN}"
        )));
    }
    // Grow as bytes arrive so a bogus length prefix on a short input cannot
    // reserve up to MAX_FIELD_LEN upfront.
    let mut buf = Vec::with_capacity(len.min(64 * 1024));
    r.by_ref().take(len as u64).read_to_end(&mut buf)?;
    if buf.len() < len {
        return Err(FormatError::UnexpectedEof);
    }
    Ok(buf)
}

/// Reads a length-prefixed field and decodes it as UTF-8.
pub(crate) fn read_string(r: &mut impl Read, field: &str) -> Result<String, FormatError> {
    let bytes = read_bytes(r)?;
    String::from_utf8(bytes)
        .map_err(|_| FormatError::InvalidData(format!("{field} is not valid utf-8")))
}

/// Reads exactly `buf.len()` bytes, returning `UnexpectedEof` on short read.
pub(crate) fn read_exact(r: &mut impl Read, buf: &mut [u8]) -> Result<(), FormatError> {
    r.read_exact(buf).map_err(|e| {
        if e.kind() == io::ErrorKind::UnexpectedEof {
            FormatError::UnexpectedEof
        } else {
            FormatError::Io(e)
        }
    })
}

// bounds & validation helpers

/// Caps pre-allocation to avoid huge upfront reservations from corrupt count fields.
pub(crate) fn capped_capacity(count: u32) -> usize {
    (count as usize).min(65_536)
}

/// Maximum element count for persisted collections (lists, sets, hashes, sorted sets).
pub(crate) const MAX_COLLECTION_COUNT: u32 = 100_000_000;

/// Validates that a deserialized collection count is within bounds.
pub(crate) fn validate_collection_count(count: u32, label: &str) -> Result<(), FormatError> {
    if count > MAX_COLLECTION_COUNT {
        return Err(FormatError::InvalidData(format!(
            "{label} count {count} exceeds max {MAX_COLLECTION_COUNT}"
        )));
    }
    Ok(())
}

/// Maximum vector dimensions allowed in persistence formats.
#[cfg(feature = "vector")]
pub(crate) const MAX_PERSISTED_VECTOR_DIMS: u32 = 65_536;

/// Largest HNSW connectivity (M) or expansion (EF) permitted in persisted files.
#[cfg(feature = "vector")]
pub(crate) const MAX_PERSISTED_HNSW_PARAM: u32 = 1024;

/// Maximum element count per vector set in persistence formats.
#[cfg(feature = "vector")]
pub(crate) const MAX_PERSISTED_VECTOR_COUNT: u32 = 10_000_000;

/// Maximum total `f32` elements (`dim * count`) for vector deserialization (~4 GB cap).
#[cfg(feature = "vector")]
pub(crate) const MAX_PERSISTED_VECTOR_TOTAL_FLOATS: u64 = 1_000_000_000;

/// Validates that the total vector element budget (`dim * count`) is within bounds.
#[cfg(feature = "vector")]
pub(crate) fn validate_vector_total(dim: u32, count: u32) -> Result<(), FormatError> {
    let total = u64::from(dim) * u64::from(count);
    if total > MAX_PERSISTED_VECTOR_TOTAL_FLOATS {
        return Err(FormatError::InvalidData(format!(
            "vector total elements ({dim} dims x {count} vectors = {total}) \
             exceeds max {MAX_PERSISTED_VECTOR_TOTAL_FLOATS}"
        )));
    }
    Ok(())
}

/// Validates persisted HNSW index parameters and vector dimensionality.
#[cfg(feature = "vector")]
pub(crate) fn validate_vector_params(
    metric: u8,
    quantization: u8,
    connectivity: u32,
    expansion_add: u32,
    dim: u32,
) -> Result<(), FormatError> {
    if metric > 2 {
        return Err(FormatError::InvalidData(format!(
            "unknown vector metric: {metric}"
        )));
    }
    if quantization > 2 {
        return Err(FormatError::InvalidData(format!(
            "unknown vector quantization: {quantization}"
        )));
    }
    if connectivity.max(expansion_add) > MAX_PERSISTED_HNSW_PARAM {
        return Err(FormatError::InvalidData(format!(
            "vector connectivity {connectivity} or expansion {expansion_add} \
             exceeds max {MAX_PERSISTED_HNSW_PARAM}"
        )));
    }
    if dim == 0 {
        return Err(FormatError::InvalidData(
            "vector dimension must be non-zero".into(),
        ));
    }
    if dim > MAX_PERSISTED_VECTOR_DIMS {
        return Err(FormatError::InvalidData(format!(
            "vector dimension {dim} exceeds max {MAX_PERSISTED_VECTOR_DIMS}"
        )));
    }
    Ok(())
}

/// Reads `dim` finite `f32` vector components from `r`.
#[cfg(feature = "vector")]
pub(crate) fn read_finite_f32s(r: &mut impl Read, dim: u32) -> Result<Vec<f32>, FormatError> {
    let mut vector = Vec::with_capacity(dim as usize);
    for _ in 0..dim {
        let v = read_f32(r)?;
        if !v.is_finite() {
            return Err(FormatError::InvalidData(format!(
                "vector component {v} is not finite"
            )));
        }
        vector.push(v);
    }
    Ok(vector)
}

// filesystem & buffer helpers

/// Zeroizes (when encryption is enabled) and clears `buf` so decrypted or
/// staged plaintext does not linger in memory.
pub(crate) fn clear_plain_buf(buf: &mut Vec<u8>) {
    #[cfg(feature = "encryption")]
    {
        use zeroize::Zeroize;
        buf.zeroize();
    }
    buf.clear();
}

/// Removes a temporary file on drop unless disarmed after a successful rename.
pub(crate) struct TempGuard {
    path: PathBuf,
    armed: bool,
}

impl TempGuard {
    pub(crate) fn new(path: PathBuf) -> Self {
        Self { path, armed: true }
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for TempGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = fs::remove_file(&self.path);
        }
    }
}

/// Opens `path` using `opts`, setting `0o600` permissions on Unix.
pub(crate) fn open_private_file(path: &Path, opts: &mut OpenOptions) -> io::Result<File> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    opts.open(path)
}

/// Resolves the parent directory to fsync for `path`, mapping an empty parent
/// (for bare relative filenames like `"shard-0.aof"`) to `"."`.
fn parent_dir_for_sync(path: &Path) -> Option<&Path> {
    match path.parent() {
        Some(p) if p.as_os_str().is_empty() => Some(Path::new(".")),
        other => other,
    }
}

/// Fsyncs the directory holding `path` so a rename into it survives a crash.
/// Best effort: some platforms cannot open a directory for syncing.
pub(crate) fn sync_parent_dir(path: &Path) {
    if let Some(dir) = parent_dir_for_sync(path).and_then(|p| File::open(p).ok()) {
        let _ = dir.sync_all();
    }
}

/// Removes any pre-existing non-directory file or symlink at `path`,
/// ignoring `NotFound`.
fn remove_stale_temp_file(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

/// Removes any pre-existing file or symlink at `path` and atomically creates
/// a fresh regular file with `0o600` permissions on Unix (`O_CREAT | O_EXCL`).
///
/// Using `create_new(true)` guarantees that a pre-existing file with looser
/// permissions (e.g. `0o644`) or a symlink can never retain its permissions
/// or redirect writes to an arbitrary target.
pub(crate) fn create_private_temp_file(path: &Path) -> io::Result<File> {
    remove_stale_temp_file(path)?;
    open_private_file(path, OpenOptions::new().write(true).create_new(true))
}

/// Like [`create_private_temp_file`], but opens the new file in append mode
/// (`O_APPEND`) so subsequent `set_len` rollbacks never write past EOF.
pub(crate) fn create_private_temp_file_append(path: &Path) -> io::Result<File> {
    remove_stale_temp_file(path)?;
    open_private_file(path, OpenOptions::new().append(true).create_new(true))
}

/// Writes `data` to `tmp` with `0o600` permissions on Unix, fsyncs it,
/// atomically renames it to `dest`, and fsyncs the parent directory.
pub(crate) fn write_atomic_private(dest: &Path, tmp: &Path, data: &[u8]) -> io::Result<()> {
    let mut file = create_private_temp_file(tmp)?;
    let mut guard = TempGuard::new(tmp.to_path_buf());
    file.write_all(data)?;
    file.sync_all()?;
    drop(file);
    fs::rename(tmp, dest)?;
    guard.disarm();
    sync_parent_dir(dest);
    Ok(())
}

/// Checks whether `data_dir` contains a leftover offline key-rotation commit
/// journal from an interrupted Phase 2 swap.
///
/// Uses `symlink_metadata` so even a dangling symlink at the journal path is
/// detected rather than silently ignored.
///
/// Returns `Ok(Some(journal_path))` if the journal entry exists, `Ok(None)` if
/// it is absent, or `Err(io_err)` if checking its metadata failed.
pub(crate) fn pending_rotation_journal(data_dir: &Path) -> io::Result<Option<PathBuf>> {
    let journal_path = data_dir.join(ROTATE_JOURNAL_FILE);
    match fs::symlink_metadata(&journal_path) {
        Ok(_) => Ok(Some(journal_path)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn u8_round_trip() {
        let mut buf = Vec::new();
        write_u8(&mut buf, 42).unwrap();
        assert_eq!(read_u8(&mut Cursor::new(&buf)).unwrap(), 42);
    }

    #[test]
    fn u16_round_trip() {
        let mut buf = Vec::new();
        write_u16(&mut buf, 12345).unwrap();
        assert_eq!(read_u16(&mut Cursor::new(&buf)).unwrap(), 12345);
    }

    #[test]
    fn u32_round_trip() {
        let mut buf = Vec::new();
        write_u32(&mut buf, 0xDEAD_BEEF).unwrap();
        assert_eq!(read_u32(&mut Cursor::new(&buf)).unwrap(), 0xDEAD_BEEF);
    }

    #[test]
    fn i64_round_trip() {
        let mut buf = Vec::new();
        write_i64(&mut buf, -1).unwrap();
        assert_eq!(read_i64(&mut Cursor::new(&buf)).unwrap(), -1);

        let mut buf2 = Vec::new();
        write_i64(&mut buf2, i64::MAX).unwrap();
        assert_eq!(read_i64(&mut Cursor::new(&buf2)).unwrap(), i64::MAX);
    }

    #[test]
    fn bytes_round_trip() {
        let mut buf = Vec::new();
        write_bytes(&mut buf, b"hello world").unwrap();
        assert_eq!(read_bytes(&mut Cursor::new(&buf)).unwrap(), b"hello world");
    }

    #[test]
    fn empty_bytes_round_trip() {
        let mut buf = Vec::new();
        write_bytes(&mut buf, b"").unwrap();
        assert_eq!(read_bytes(&mut Cursor::new(&buf)).unwrap(), b"");
    }

    #[test]
    fn read_string_rejects_invalid_utf8() {
        let mut buf = Vec::new();
        write_bytes(&mut buf, &[0xFF, 0xFE]).unwrap();
        let err = read_string(&mut Cursor::new(&buf), "key").unwrap_err();
        assert!(matches!(err, FormatError::InvalidData(_)));
    }

    #[test]
    fn crc32_deterministic() {
        let a = crc32(b"test data");
        let b = crc32(b"test data");
        assert_eq!(a, b);
        assert_ne!(a, crc32(b"different data"));
    }

    #[test]
    fn verify_crc32_pass() {
        let data = b"check me";
        let checksum = crc32(data);
        verify_crc32(data, checksum).unwrap();
    }

    #[test]
    fn verify_crc32_fail() {
        let err = verify_crc32(b"data", 0xBAD).unwrap_err();
        assert!(matches!(err, FormatError::ChecksumMismatch { .. }));
    }

    #[test]
    fn truncated_input_returns_eof() {
        let buf = [0u8; 2]; // too short for u32
        let err = read_u32(&mut Cursor::new(&buf)).unwrap_err();
        assert!(matches!(err, FormatError::UnexpectedEof));
    }

    #[test]
    fn empty_input_returns_eof() {
        let err = read_u8(&mut Cursor::new(&[])).unwrap_err();
        assert!(matches!(err, FormatError::UnexpectedEof));
    }

    #[test]
    fn read_bytes_with_a_length_past_the_input_returns_eof() {
        let mut buf = Vec::new();
        write_u32(&mut buf, 400 * 1024 * 1024).unwrap();
        buf.extend_from_slice(b"abc");
        let err = read_bytes(&mut Cursor::new(&buf)).unwrap_err();
        assert!(matches!(err, FormatError::UnexpectedEof));
    }

    #[test]
    fn read_bytes_rejects_oversized_length() {
        let bogus_len = (MAX_FIELD_LEN as u32) + 1;
        let mut buf = Vec::new();
        write_u32(&mut buf, bogus_len).unwrap();
        let err = read_bytes(&mut Cursor::new(&buf)).unwrap_err();
        assert!(matches!(err, FormatError::InvalidData(_)));
    }

    #[test]
    fn u64_round_trip() {
        let mut buf = Vec::new();
        write_u64(&mut buf, 0x0123_4567_89AB_CDEF).unwrap();
        assert_eq!(
            read_u64(&mut Cursor::new(&buf)).unwrap(),
            0x0123_4567_89AB_CDEF
        );
    }

    #[cfg(feature = "vector")]
    #[test]
    fn validate_vector_params_rejects_zero_dim() {
        let err = validate_vector_params(0, 0, 16, 64, 0).unwrap_err();
        assert!(matches!(err, FormatError::InvalidData(_)));
        validate_vector_params(0, 0, 16, 64, 1).unwrap();
    }

    #[test]
    fn hll_registers_round_trip_and_rejects_bad_lengths() {
        let valid = vec![0x2Au8; HLL_DENSE_SIZE];
        let mut buf = Vec::new();
        write_hll_registers(&mut buf, &valid).unwrap();
        assert_eq!(read_hll_registers(&mut Cursor::new(&buf)).unwrap(), valid);

        // Wrong length on write
        assert!(matches!(
            write_hll_registers(&mut Vec::new(), &[0u8; 10]),
            Err(FormatError::InvalidData(_))
        ));

        // Wrong declared length on read (both small and huge OOM attempt)
        for bad_len in [
            0u32,
            1,
            (HLL_DENSE_SIZE - 1) as u32,
            (HLL_DENSE_SIZE + 1) as u32,
            u32::MAX,
        ] {
            let mut raw = Vec::new();
            write_u32(&mut raw, bad_len).unwrap();
            assert!(matches!(
                read_hll_registers(&mut Cursor::new(&raw)),
                Err(FormatError::InvalidData(_))
            ));
        }

        // Exact declared length but truncated body returns UnexpectedEof
        let mut truncated = Vec::new();
        write_u32(&mut truncated, HLL_DENSE_SIZE as u32).unwrap();
        truncated.extend_from_slice(&[0u8; 100]);
        assert!(matches!(
            read_hll_registers(&mut Cursor::new(&truncated)),
            Err(FormatError::UnexpectedEof)
        ));
    }

    #[test]
    fn parent_dir_for_sync_maps_bare_relative_path_to_dot() {
        assert_eq!(
            parent_dir_for_sync(Path::new("shard-0.aof")),
            Some(Path::new("."))
        );
        assert_eq!(
            parent_dir_for_sync(Path::new("dir/shard-0.aof")),
            Some(Path::new("dir"))
        );
        assert_eq!(
            parent_dir_for_sync(Path::new("/data/shard-0.aof")),
            Some(Path::new("/data"))
        );
        assert_eq!(parent_dir_for_sync(Path::new("/")), None);
    }

    #[cfg(unix)]
    #[test]
    fn create_private_temp_file_replaces_world_readable_file_and_symlink_safely() {
        use std::os::unix::fs::{symlink, MetadataExt, PermissionsExt};

        let dir = tempfile::tempdir().unwrap();
        let tmp = dir.path().join("file.tmp");
        let dest = dir.path().join("file.dat");

        // Pre-existing 0o644 regular file must be unlinked and recreated as a
        // fresh 0o600 inode rather than keeping 0o644 permissions. Hold an open
        // handle to the old file so ext4 cannot immediately recycle `old_ino`.
        fs::write(&tmp, b"stale").unwrap();
        fs::set_permissions(&tmp, fs::Permissions::from_mode(0o644)).unwrap();
        let mut old_handle = fs::File::open(&tmp).unwrap();
        let old_ino = fs::symlink_metadata(&tmp).unwrap().ino();

        {
            let mut f = create_private_temp_file(&tmp).unwrap();
            f.write_all(b"secret").unwrap();
        }
        let meta = fs::symlink_metadata(&tmp).unwrap();
        assert!(meta.is_file());
        assert_eq!(meta.permissions().mode() & 0o777, 0o600);
        assert_ne!(meta.ino(), old_ino);
        assert_eq!(fs::read(&tmp).unwrap(), b"secret");
        let mut old_contents = Vec::new();
        std::io::Read::read_to_end(&mut old_handle, &mut old_contents).unwrap();
        assert_eq!(old_contents, b"stale");
        drop(old_handle);

        // Pre-existing symlink at `tmp` must be unlinked without touching its
        // target, and the final file must be a 0o600 regular file.
        let target = dir.path().join("victim.txt");
        fs::write(&target, b"untouched").unwrap();
        fs::remove_file(&tmp).unwrap();
        symlink(&target, &tmp).unwrap();

        write_atomic_private(&dest, &tmp, b"fresh-payload").unwrap();
        assert_eq!(fs::read(&target).unwrap(), b"untouched");
        let dest_meta = fs::symlink_metadata(&dest).unwrap();
        assert!(dest_meta.is_file());
        assert!(!dest_meta.file_type().is_symlink());
        assert_eq!(dest_meta.permissions().mode() & 0o777, 0o600);
        assert_eq!(fs::read(&dest).unwrap(), b"fresh-payload");

        // A pre-existing directory at `tmp` must be rejected and left intact.
        let dir_tmp = dir.path().join("dir.tmp");
        fs::create_dir(&dir_tmp).unwrap();
        assert!(create_private_temp_file(&dir_tmp).is_err());
        assert!(dir_tmp.is_dir());
    }
}
