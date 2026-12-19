//! Append-only file for recording mutations.
//!
//! Each shard writes its own AOF file (`shard-{id}.aof`): a header, then one
//! frame per record, in the layout described in [`crate::frame`]. Records
//! are written after successful mutations.

use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{BufReader, Write};
use std::path::{Path, PathBuf};

use crate::format::{self, FormatError};
use crate::frame::{self, Codec, Frame, Key};

#[cfg(feature = "encryption")]
use zeroize::{Zeroize, Zeroizing};

mod record;

pub use crate::frame::{MAX_ENCRYPTED_FRAMES, REKEY_THRESHOLD_FRAMES};
pub use record::AofRecord;

/// Capacity threshold above which reusable writer buffers are shrunk after flush.
const MAX_RETAINED_BUF_CAP: usize = 256 * 1024;
/// Target capacity when shrinking an oversized writer buffer after flush.
const SHRUNK_BUF_CAP: usize = 64 * 1024;

/// Shrinks `buf` when its spare capacity has grown past [`MAX_RETAINED_BUF_CAP`].
fn shrink_if_oversized(buf: &mut Vec<u8>) {
    if buf.capacity() > MAX_RETAINED_BUF_CAP {
        buf.shrink_to(SHRUNK_BUF_CAP);
    }
}

/// Zeroizes and clears `buf` so decrypted or staged plaintext does not linger.
#[cfg(feature = "encryption")]
fn zeroize_and_clear(buf: &mut Vec<u8>) {
    buf.zeroize();
    buf.clear();
}

/// Configurable fsync policy for the AOF writer.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum FsyncPolicy {
    /// fsync after every write. safest, slowest.
    Always,
    /// fsync once per second. the shard tick drives this.
    #[default]
    EverySec,
    /// let the OS decide when to flush. fastest, least durable.
    No,
}

/// Appends AOF records to a file.
///
/// [`write_record`](Self::write_record) only encodes a record into memory.
/// [`flush`](Self::flush) writes everything queued with one `write` call, so
/// the file holds whole records only: if the write fails part way, the file
/// is cut back to the last whole record and the queued records stay queued
/// for the next flush. Dropping the writer flushes and fsyncs.
pub struct AofWriter {
    file: File,
    path: PathBuf,
    /// Encodes records for this file.
    codec: Codec,
    /// The key new files are encrypted with.
    key: Option<Key>,
    /// Shard ID bound into new encrypted AOF headers (version 7).
    shard_id: Option<u16>,
    /// Encoded records not yet written to the file.
    pending: Vec<u8>,
    /// Reusable plaintext staging buffer for encrypted writes.
    #[cfg(feature = "encryption")]
    scratch: Zeroizing<Vec<u8>>,
    /// Length of the file up to the end of the last whole record.
    written_len: u64,
    /// A failed write left bytes past `written_len` that could not be cut
    /// off. The next flush cuts them off before writing.
    torn: bool,
    /// The existing file is in a different format than this writer writes,
    /// or ends in a torn/unreadable tail. See [`AofWriter::needs_rewrite`].
    needs_rewrite: bool,
}

impl AofWriter {
    /// Opens (or creates) a plaintext AOF file. A new file gets a header;
    /// an existing one is appended to.
    pub fn open(path: impl Into<PathBuf>) -> Result<Self, FormatError> {
        Self::open_with(path.into(), None, None)
    }

    /// Opens (or creates) an AOF file encrypted with `key` using the legacy v6
    /// header (not bound to a specific shard ID). Prefer
    /// [`open_encrypted_for_shard`](Self::open_encrypted_for_shard) for
    /// shard-scoped AOF files.
    #[cfg(feature = "encryption")]
    pub fn open_encrypted(path: impl Into<PathBuf>, key: Key) -> Result<Self, FormatError> {
        Self::open_with(path.into(), Some(key), None)
    }

    /// Opens (or creates) a shard-bound encrypted AOF file (version 7) that
    /// authenticates `shard_id` into its HKDF-derived file key.
    #[cfg(feature = "encryption")]
    pub fn open_encrypted_for_shard(
        path: impl Into<PathBuf>,
        key: Key,
        shard_id: u16,
    ) -> Result<Self, FormatError> {
        Self::open_with(path.into(), Some(key), Some(shard_id))
    }

    fn open_with(
        path: PathBuf,
        key: Option<Key>,
        shard_id: Option<u16>,
    ) -> Result<Self, FormatError> {
        let existing_len = match fs::metadata(&path) {
            Ok(m) => Some(m.len()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(e.into()),
        };

        // A brand-new or 0-byte AOF is initialized atomically via a temp file +
        // fsync + rename so a crash mid-header cannot leave a truncated file.
        // An existing non-empty file is scanned; any format/shard mismatch,
        // corruption, or torn tail locks the codec (`LockedNeedsRewrite`) and
        // sets `needs_rewrite = true` so the writer can never silently emit
        // plaintext or append past a torn tail.
        let (file, codec, needs_rewrite, written_len) = match existing_len {
            None | Some(0) => {
                let tmp_path = path.with_extension("aof.tmp");
                match fs::remove_file(&tmp_path) {
                    Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
                    _ => {}
                }
                let mut tmp_file = format::open_private_file(
                    &tmp_path,
                    OpenOptions::new().create(true).append(true),
                )?;
                let mut header = Vec::with_capacity(frame::MAX_AOF_HEADER_LEN);
                let codec = match frame::write_header_with_shard(
                    &mut header,
                    format::AOF_MAGIC,
                    key.as_ref(),
                    shard_id,
                ) {
                    Ok(codec) => codec,
                    Err(e) => {
                        drop(tmp_file);
                        let _ = fs::remove_file(&tmp_path);
                        return Err(e);
                    }
                };
                if let Err(e) = tmp_file
                    .write_all(&header)
                    .and_then(|()| tmp_file.sync_all())
                {
                    drop(tmp_file);
                    let _ = fs::remove_file(&tmp_path);
                    return Err(e.into());
                }
                if let Err(e) = fs::rename(&tmp_path, &path) {
                    drop(tmp_file);
                    let _ = fs::remove_file(&tmp_path);
                    return Err(e.into());
                }
                format::sync_parent_dir(&path);
                (tmp_file, codec, false, header.len() as u64)
            }
            Some(_) => {
                let file =
                    format::open_private_file(&path, OpenOptions::new().read(true).append(true))?;
                let file_len = file.metadata()?.len();
                let mut reader = BufReader::new(&file);
                let found = frame::read_header_with_shard(
                    &mut reader,
                    format::AOF_MAGIC,
                    key.as_ref(),
                    shard_id,
                )
                .and_then(|(mut codec, _, file_shard_id)| {
                    if file_shard_id != shard_id {
                        return Ok(None);
                    }
                    if codec.skip_frames(&mut reader)? {
                        Ok(Some(codec))
                    } else {
                        Ok(None)
                    }
                });
                match found {
                    Ok(Some(codec)) => (file, codec, false, file_len),
                    Ok(None) | Err(_) => (file, Codec::LockedNeedsRewrite, true, file_len),
                }
            }
        };

        Ok(Self {
            file,
            path,
            codec,
            key,
            shard_id,
            pending: Vec::new(),
            #[cfg(feature = "encryption")]
            scratch: Zeroizing::new(Vec::new()),
            written_len,
            torn: false,
            needs_rewrite,
        })
    }

    /// Whether the existing file is in a different format than this writer
    /// writes (such as after encryption was turned on or off, or upgrading to
    /// shard-bound v7), or ends in a torn tail. Appending is refused until
    /// the caller snapshots the data and calls [`truncate`](Self::truncate) or
    /// [`truncate_with_records`](Self::truncate_with_records).
    pub fn needs_rewrite(&self) -> bool {
        self.needs_rewrite
    }

    /// Whether this encrypted AOF has reached [`REKEY_THRESHOLD_FRAMES`] and
    /// should be rewritten/rotated with a fresh salt before reaching
    /// [`MAX_ENCRYPTED_FRAMES`]. Always `false` for plaintext writers.
    pub fn needs_rekey(&self) -> bool {
        self.codec.needs_rekey()
    }

    /// Queues a record. It reaches the file on the next
    /// [`flush`](Self::flush) or [`sync`](Self::sync).
    pub fn write_record(&mut self, record: &AofRecord) -> Result<(), FormatError> {
        if self.needs_rewrite {
            return Err(FormatError::InvalidData(
                "AOF requires rewrite before further writes".into(),
            ));
        }
        encode_record(
            &mut self.codec,
            record,
            &mut self.pending,
            #[cfg(feature = "encryption")]
            &mut self.scratch,
        )
    }

    /// Writes the queued records to the OS. On failure the file is cut
    /// back to its last whole record and the records stay queued.
    pub fn flush(&mut self) -> Result<(), FormatError> {
        append_whole(
            &mut self.file,
            &mut self.pending,
            &mut self.written_len,
            &mut self.torn,
        )?;
        shrink_if_oversized(&mut self.pending);
        #[cfg(feature = "encryption")]
        {
            zeroize_and_clear(&mut self.scratch);
            shrink_if_oversized(&mut self.scratch);
        }
        Ok(())
    }

    /// Writes the queued records and fsyncs the file.
    pub fn sync(&mut self) -> Result<(), FormatError> {
        self.flush()?;
        self.file.sync_data()?;
        Ok(())
    }

    /// Returns the file path.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Starts the AOF over after a snapshot, with just a header and a
    /// checkpoint naming the snapshot by its 64-bit `snapshot_id`.
    ///
    /// Uses write-to-temp-then-rename for crash safety: the old AOF
    /// remains intact until the new file is fully synced and atomically
    /// renamed into place. If this fails, the old file stays in use.
    pub fn truncate(&mut self, snapshot_id: u64) -> Result<(), FormatError> {
        self.truncate_with_records(snapshot_id, &[])
    }

    /// Atomically replaces the AOF with `[Header, Checkpoint(snapshot_id), ...initial_records]`.
    ///
    /// Writes all initial records (such as persisted Protobuf schema
    /// registrations) into `.aof.tmp`, calls `sync_all()`, atomically renames
    /// over the active AOF, and fsyncs the parent directory. This eliminates
    /// any crash window between truncation and writing post-checkpoint records.
    pub fn truncate_with_records(
        &mut self,
        snapshot_id: u64,
        initial_records: &[AofRecord],
    ) -> Result<(), FormatError> {
        // the snapshot holds the queued records' writes too, but they should
        // still reach the old file in case the rename below fails. that
        // can fail when the disk is full, which is when a rewrite is most
        // needed, so it doesn't stop the rewrite: the records stay queued
        // until the rename replaces the file
        let _ = self.flush();

        // write a fresh header, checkpoint, and initial records to a temp file
        // next to the real AOF. the file is opened for appending like the real
        // one, which needs it to start empty
        let tmp_path = self.path.with_extension("aof.tmp");
        match fs::remove_file(&tmp_path) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
            _ => {}
        }
        let mut tmp_file =
            format::open_private_file(&tmp_path, OpenOptions::new().create(true).append(true))?;

        let write_result = (|| -> Result<(Codec, usize), FormatError> {
            let mut contents = Vec::new();
            let mut codec = frame::write_header_with_shard(
                &mut contents,
                format::AOF_MAGIC,
                self.key.as_ref(),
                self.shard_id,
            )?;
            encode_record(
                &mut codec,
                &AofRecord::Checkpoint { snapshot_id },
                &mut contents,
                #[cfg(feature = "encryption")]
                &mut self.scratch,
            )?;
            for record in initial_records {
                encode_record(
                    &mut codec,
                    record,
                    &mut contents,
                    #[cfg(feature = "encryption")]
                    &mut self.scratch,
                )?;
            }
            tmp_file.write_all(&contents)?;
            tmp_file.sync_all()?;
            Ok((codec, contents.len()))
        })();

        let (codec, written_len) = match write_result {
            Ok(res) => res,
            Err(e) => {
                drop(tmp_file);
                let _ = fs::remove_file(&tmp_path);
                return Err(e);
            }
        };

        // atomic rename: old AOF is replaced only after new file is durable.
        // the open handle follows the file to its new name, so there is
        // nothing to reopen
        if let Err(e) = fs::rename(&tmp_path, &self.path) {
            drop(tmp_file);
            let _ = fs::remove_file(&tmp_path);
            return Err(e.into());
        }
        format::sync_parent_dir(&self.path);
        self.file = tmp_file;
        self.codec = codec;
        self.pending.clear();
        shrink_if_oversized(&mut self.pending);
        #[cfg(feature = "encryption")]
        {
            zeroize_and_clear(&mut self.scratch);
            shrink_if_oversized(&mut self.scratch);
        }
        self.written_len = written_len as u64;
        self.torn = false;
        self.needs_rewrite = false;
        Ok(())
    }
}

/// Appends `record` to `out` as one frame.
fn encode_record(
    codec: &mut Codec,
    record: &AofRecord,
    out: &mut Vec<u8>,
    #[cfg(feature = "encryption")] scratch: &mut Vec<u8>,
) -> Result<(), FormatError> {
    match codec {
        Codec::Plain => frame::write_frame_with(out, |buf| record.encode_into(buf)),
        #[cfg(feature = "encryption")]
        Codec::Encrypted { .. } => {
            zeroize_and_clear(scratch);
            let res = record
                .encode_into(scratch)
                .and_then(|()| frame::write_frame_with(out, |buf| codec.seal_append(scratch, buf)));
            zeroize_and_clear(scratch);
            res
        }
        Codec::LockedNeedsRewrite => Err(FormatError::InvalidData(
            "AOF requires rewrite before further writes".into(),
        )),
    }
}

/// A file that records are appended to. A trait so tests can make writes
/// fail part way.
trait AppendFile: Write {
    fn set_len(&self, len: u64) -> std::io::Result<()>;
}

impl AppendFile for File {
    fn set_len(&self, len: u64) -> std::io::Result<()> {
        File::set_len(self, len)
    }
}

/// Appends `pending` to `file`, which is opened for appending and holds
/// `written_len` bytes of whole records, and empties `pending`.
///
/// A failed write may leave part of a record behind, which would make the
/// records appended after it unreadable. The file is cut back to
/// `written_len` then, and `pending` is kept for the next call. If even
/// that fails, `torn` is set and the next call cuts it back first.
fn append_whole(
    file: &mut impl AppendFile,
    pending: &mut Vec<u8>,
    written_len: &mut u64,
    torn: &mut bool,
) -> std::io::Result<()> {
    if *torn {
        file.set_len(*written_len)?;
        *torn = false;
    }
    if pending.is_empty() {
        return Ok(());
    }
    if let Err(e) = file.write_all(pending) {
        *torn = file.set_len(*written_len).is_err();
        return Err(e);
    }
    *written_len += pending.len() as u64;
    pending.clear();
    Ok(())
}

impl Drop for AofWriter {
    fn drop(&mut self) {
        if let Err(e) = self.sync() {
            tracing::error!(path = %self.path.display(), "final aof sync failed: {e}");
        }
        #[cfg(feature = "encryption")]
        self.scratch.zeroize();
    }
}

/// Reader for iterating over AOF records.
pub struct AofReader {
    reader: BufReader<File>,
    codec: Codec,
    /// End offset of the last whole record read. See [`AofReader::valid_len`].
    valid_len: u64,
    /// Reusable buffer for reading and decrypting frame bodies.
    #[cfg(feature = "encryption")]
    buf: Zeroizing<Vec<u8>>,
    #[cfg(not(feature = "encryption"))]
    buf: Vec<u8>,
}

impl fmt::Debug for AofReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AofReader")
            .field("encrypted", &self.codec.is_encrypted())
            .finish()
    }
}

impl AofReader {
    /// Opens a plaintext AOF file and reads the header.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, FormatError> {
        Self::open_with(path.as_ref(), None, None)
    }

    /// Opens an encrypted AOF file (either legacy v6 or shard-bound v7)
    /// without enforcing a specific shard ID.
    #[cfg(feature = "encryption")]
    pub fn open_encrypted(path: impl AsRef<Path>, key: &Key) -> Result<Self, FormatError> {
        Self::open_with(path.as_ref(), Some(key), None)
    }

    /// Opens an encrypted AOF file for `shard_id`.
    ///
    /// For v7 shard-bound AOF files, refuses files whose header names a
    /// different shard ID (and binds `shard_id` into HKDF key derivation).
    /// Legacy v6 encrypted AOF files remain readable for upgrade compatibility.
    #[cfg(feature = "encryption")]
    pub fn open_encrypted_for_shard(
        path: impl AsRef<Path>,
        key: &Key,
        shard_id: u16,
    ) -> Result<Self, FormatError> {
        Self::open_with(path.as_ref(), Some(key), Some(shard_id))
    }

    pub(crate) fn open_with(
        path: &Path,
        key: Option<&Key>,
        expected_shard_id: Option<u16>,
    ) -> Result<Self, FormatError> {
        let mut reader = BufReader::new(File::open(path)?);
        let (codec, header_len, _) =
            frame::read_header_with_shard(&mut reader, format::AOF_MAGIC, key, expected_shard_id)?;
        Ok(Self {
            reader,
            codec,
            valid_len: header_len as u64,
            #[cfg(feature = "encryption")]
            buf: Zeroizing::new(Vec::new()),
            #[cfg(not(feature = "encryption"))]
            buf: Vec::new(),
        })
    }

    /// Reads the next record from the AOF.
    ///
    /// Returns `Ok(None)` at end of file. A record cut short by a crash
    /// mid-write also returns `Ok(None)`; [`valid_len`](Self::valid_len)
    /// then tells the caller where the whole records end.
    pub fn read_record(&mut self) -> Result<Option<AofRecord>, FormatError> {
        #[cfg(feature = "encryption")]
        zeroize_and_clear(&mut self.buf);
        match frame::read_frame(&mut self.reader, &mut self.buf)? {
            (Frame::End | Frame::Torn, _) => Ok(None),
            (Frame::Body, consumed) => {
                let res = self
                    .codec
                    .open(&mut self.buf)
                    .and_then(AofRecord::from_bytes);
                #[cfg(feature = "encryption")]
                zeroize_and_clear(&mut self.buf);
                let record = res?;
                self.valid_len += consumed as u64;
                Ok(Some(record))
            }
        }
    }

    /// Byte length of the file prefix that holds the header and every
    /// record read so far. Anything past it after `read_record` returns
    /// `None` is a partial record left by a crash.
    pub fn valid_len(&self) -> u64 {
        self.valid_len
    }
}

/// Returns the current unix time in milliseconds.
pub fn unix_now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis().min(u64::MAX as u128) as u64)
}

/// Returns the milliseconds left until an absolute unix-ms deadline, or
/// `None` once it has passed.
pub fn ms_until(timestamp_ms: u64) -> Option<u64> {
    timestamp_ms.checked_sub(unix_now_ms()).filter(|&ms| ms > 0)
}

/// Returns the AOF file path for a given shard in a data directory.
pub fn aof_path(data_dir: &Path, shard_id: u16) -> PathBuf {
    data_dir.join(format!("shard-{shard_id}.aof"))
}

#[cfg(test)]
mod tests;
