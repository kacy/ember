//! Append-only file for recording mutations.
//!
//! Each shard writes its own AOF file (`shard-{id}.aof`): a header, then one
//! frame per record, in the layout described in [`crate::frame`]. Records
//! are written after successful mutations.

use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{BufReader, BufWriter, Write};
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

/// Streams `records` one frame at a time through `writer`, reusing `frame_buf`
/// (and `scratch` when encryption is enabled) so large AOF rewrites never
/// accumulate all encoded records into a single contiguous buffer.
fn stream_records_to_buf_writer(
    writer: &mut BufWriter<File>,
    codec: &mut Codec,
    records: &[AofRecord],
    frame_buf: &mut Vec<u8>,
    #[cfg(feature = "encryption")] scratch: &mut Vec<u8>,
) -> Result<u64, FormatError> {
    let mut bytes_written: u64 = 0;
    for record in records {
        frame_buf.clear();
        encode_record(
            codec,
            record,
            frame_buf,
            #[cfg(feature = "encryption")]
            scratch,
        )?;
        writer.write_all(frame_buf)?;
        bytes_written = bytes_written.saturating_add(frame_buf.len() as u64);
        shrink_if_oversized(frame_buf);
    }
    Ok(bytes_written)
}

/// Parameters required to build a compacted replacement AOF off the shard
/// thread via [`AofRewriteTarget::stage`].
pub struct AofRewriteTarget {
    path: PathBuf,
    key: Option<Key>,
    shard_id: Option<u16>,
}

/// A fully written and `sync_all`'d sibling `.aof.tmp` replacement file ready
/// to absorb any final tail records and atomically replace the live AOF via
/// [`AofWriter::install_staged`].
///
/// Dropping a `StagedAof` without installing it automatically deletes the
/// temporary `.aof.tmp` file via [`format::TempGuard`].
pub struct StagedAof {
    file: File,
    target_path: PathBuf,
    tmp: format::TempGuard,
    codec: Codec,
    written_len: u64,
}

impl AofRewriteTarget {
    /// Streams `[Header, Checkpoint(snapshot_id), ...schema_records, ...post_snapshot_records]`
    /// into a sibling `.aof.tmp` file through a `BufWriter<File>` and calls
    /// `sync_all()`.
    ///
    /// Safe to execute off the shard thread (e.g. inside `spawn_blocking`):
    /// leaves the live AOF untouched until [`AofWriter::install_staged`]
    /// atomically renames the staged file into place.
    pub fn stage(
        self,
        snapshot_id: u64,
        schema_records: &[AofRecord],
        post_snapshot_records: &[AofRecord],
    ) -> Result<StagedAof, FormatError> {
        let checkpoint = [AofRecord::Checkpoint { snapshot_id }];
        stage_aof_slices(
            self.path,
            self.key.as_ref(),
            self.shard_id,
            &[&checkpoint, schema_records, post_snapshot_records],
        )
    }
}

/// Streams a fresh AOF header followed by every slice in `record_slices` into
/// a sibling `.aof.tmp` file via `BufWriter<File>`, flushes, and calls
/// `sync_all()`.
fn stage_aof_slices(
    target_path: PathBuf,
    key: Option<&Key>,
    shard_id: Option<u16>,
    record_slices: &[&[AofRecord]],
) -> Result<StagedAof, FormatError> {
    let tmp_path = target_path.with_extension("aof.tmp");
    let tmp_file = format::create_private_temp_file_append(&tmp_path)?;
    let guard = format::TempGuard::new(tmp_path);
    let mut writer = BufWriter::new(tmp_file);

    let mut frame_buf = Vec::with_capacity(frame::MAX_AOF_HEADER_LEN);
    let mut codec =
        frame::write_header_with_shard(&mut frame_buf, format::AOF_MAGIC, key, shard_id)?;
    writer.write_all(&frame_buf)?;
    let mut written_len = frame_buf.len() as u64;

    #[cfg(feature = "encryption")]
    let mut scratch = Zeroizing::new(Vec::new());

    for slice in record_slices {
        if slice.is_empty() {
            continue;
        }
        written_len = written_len.saturating_add(stream_records_to_buf_writer(
            &mut writer,
            &mut codec,
            slice,
            &mut frame_buf,
            #[cfg(feature = "encryption")]
            &mut scratch,
        )?);
    }

    let tmp_file = writer
        .into_inner()
        .map_err(|e| FormatError::Io(e.into_error()))?;
    tmp_file.sync_all()?;

    Ok(StagedAof {
        file: tmp_file,
        target_path,
        tmp: guard,
        codec,
        written_len,
    })
}

/// Atomically creates or replaces an AOF at `path` via a sibling `.aof.tmp`
/// file: streams the header plus `record_slices` through a `BufWriter<File>`,
/// calls `sync_all()`, atomically renames into `path`, and fsyncs the parent
/// directory.
fn create_atomic_aof(
    path: &Path,
    key: Option<&Key>,
    shard_id: Option<u16>,
    record_slices: &[&[AofRecord]],
) -> Result<(File, Codec, u64), FormatError> {
    let mut staged = stage_aof_slices(path.to_path_buf(), key, shard_id, record_slices)?;
    fs::rename(staged.tmp.path(), path)?;
    staged.tmp.disarm();
    format::sync_parent_dir(path);
    Ok((staged.file, staged.codec, staged.written_len))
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
                let (file, codec, written_len) =
                    create_atomic_aof(&path, key.as_ref(), shard_id, &[])?;
                (file, codec, false, written_len)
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

    /// Whether this encrypted AOF has reached [`MAX_ENCRYPTED_FRAMES`] and
    /// cannot seal any further frames until rewritten with a fresh salt via
    /// [`truncate`](Self::truncate), [`truncate_with_records`](Self::truncate_with_records),
    /// or [`install_staged`](Self::install_staged). Always `false` for plaintext writers.
    pub fn is_frame_limit_reached(&self) -> bool {
        self.codec.is_encrypted() && self.codec.position() >= MAX_ENCRYPTED_FRAMES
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

    /// Atomically queues every record in `records` into the pending buffer.
    ///
    /// If encoding or sealing any record fails mid-slice, rolls back both
    /// `self.pending` and the encrypted frame counter to their original values
    /// so neither subsequent flushes nor [`Drop`] ever emit a truncated batch.
    pub fn write_records(&mut self, records: &[AofRecord]) -> Result<(), FormatError> {
        if self.needs_rewrite {
            return Err(FormatError::InvalidData(
                "AOF requires rewrite before further writes".into(),
            ));
        }
        let orig_len = self.pending.len();
        let orig_pos = self.codec.position();
        for record in records {
            if let Err(e) = encode_record(
                &mut self.codec,
                record,
                &mut self.pending,
                #[cfg(feature = "encryption")]
                &mut self.scratch,
            ) {
                self.pending.truncate(orig_len);
                self.codec.rewind_to(orig_pos);
                return Err(e);
            }
        }
        Ok(())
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
            format::clear_plain_buf(&mut self.scratch);
            shrink_if_oversized(&mut self.scratch);
        }
        Ok(())
    }

    /// Writes the queued records and fsyncs the file data.
    pub fn sync(&mut self) -> Result<(), FormatError> {
        self.flush()?;
        self.file.sync_data()?;
        Ok(())
    }

    /// Writes the queued records and durably fsyncs both file data and metadata.
    pub fn sync_all(&mut self) -> Result<(), FormatError> {
        self.flush()?;
        self.file.sync_all()?;
        Ok(())
    }

    /// Returns a sendable target for staging a compacted replacement AOF off
    /// the shard thread via [`AofRewriteTarget::stage`].
    pub fn rewrite_target(&self) -> AofRewriteTarget {
        AofRewriteTarget {
            path: self.path.clone(),
            key: self.key.clone(),
            shard_id: self.shard_id,
        }
    }

    /// Appends any final `tail_records` to a pre-staged `.aof.tmp` file (syncing
    /// it again if `tail_records` is non-empty), atomically renames it over the
    /// active AOF, fsyncs the parent directory, and switches this writer to the
    /// new handle and codec.
    ///
    /// On error, drops `staged` (deleting `.aof.tmp`) and leaves the active AOF
    /// file and writer state untouched.
    pub fn install_staged(
        &mut self,
        mut staged: StagedAof,
        tail_records: &[AofRecord],
    ) -> Result<(), FormatError> {
        if staged.target_path != self.path {
            return Err(FormatError::InvalidData(
                "staged AOF target path does not match active writer path".into(),
            ));
        }

        // Best-effort flush of queued records to the old file in case the
        // tail write or atomic rename below fails.
        let _ = self.flush();

        if !tail_records.is_empty() {
            let mut writer = BufWriter::new(staged.file);
            let mut frame_buf = Vec::new();
            let added = stream_records_to_buf_writer(
                &mut writer,
                &mut staged.codec,
                tail_records,
                &mut frame_buf,
                #[cfg(feature = "encryption")]
                &mut self.scratch,
            )?;
            let file = writer
                .into_inner()
                .map_err(|e| FormatError::Io(e.into_error()))?;
            file.sync_all()?;
            staged.file = file;
            staged.written_len = staged.written_len.saturating_add(added);
        }

        fs::rename(staged.tmp.path(), &self.path)?;
        staged.tmp.disarm();
        format::sync_parent_dir(&self.path);

        self.file = staged.file;
        self.codec = staged.codec;
        self.pending.clear();
        shrink_if_oversized(&mut self.pending);
        #[cfg(feature = "encryption")]
        {
            format::clear_plain_buf(&mut self.scratch);
            shrink_if_oversized(&mut self.scratch);
        }
        self.written_len = staged.written_len;
        self.torn = false;
        self.needs_rewrite = false;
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

        // Stream a fresh header, checkpoint, and initial records to a temp file
        // next to the real AOF, sync it, and rename it into place. The open
        // handle follows the file across the rename so nothing needs reopening.
        let checkpoint = [AofRecord::Checkpoint { snapshot_id }];
        let (tmp_file, codec, written_len) = create_atomic_aof(
            &self.path,
            self.key.as_ref(),
            self.shard_id,
            &[&checkpoint, initial_records],
        )?;
        self.file = tmp_file;
        self.codec = codec;
        self.pending.clear();
        shrink_if_oversized(&mut self.pending);
        #[cfg(feature = "encryption")]
        {
            format::clear_plain_buf(&mut self.scratch);
            shrink_if_oversized(&mut self.scratch);
        }
        self.written_len = written_len;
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
            format::clear_plain_buf(scratch);
            let res = record
                .encode_into(scratch)
                .and_then(|()| frame::write_frame_with(out, |buf| codec.seal_append(scratch, buf)));
            format::clear_plain_buf(scratch);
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
        format::clear_plain_buf(&mut self.buf);
        match frame::read_frame(&mut self.reader, &mut self.buf)? {
            (Frame::End | Frame::Torn, _) => Ok(None),
            (Frame::Body, consumed) => {
                let res = self
                    .codec
                    .open(&mut self.buf)
                    .and_then(AofRecord::from_bytes);
                format::clear_plain_buf(&mut self.buf);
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
