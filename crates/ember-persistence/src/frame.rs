//! The layout shared by AOF and snapshot files.
//!
//! Each file starts with a header:
//! ```text
//! [magic: 4B][version: 1B][flags: 1B][salt: 16B, only when encrypted]
//! ```
//! Records and snapshot entries are then stored as frames:
//! ```text
//! [len: 4B][!len: 4B][body: len B][crc32 of body: 4B]
//! ```
//! Without encryption the body is the record's bytes. With it, the body is
//! `[nonce: 12B][ciphertext]`, encrypted with a key derived from the master
//! key and the file's salt and authenticated with the frame's position in
//! the file, counting from 0. All integers are little-endian.
//!
//! The inverted copy of the length tells a damaged length apart from a
//! frame cut short. A crash while appending leaves a prefix of one frame:
//! either fewer than 8 bytes, or a length that checks out and more bytes
//! than are left. Some filesystems instead leave the end of the file
//! zeroed. Readers report both as [`Frame::Torn`]. Any other damage, a
//! length that fails its check or a body that fails its CRC, is an error.

use std::io::{self, Read, Write};

use crate::format::{self, FormatError};

/// The default file layout version.
pub(crate) const VERSION: u8 = 6;

/// Shard-bound encrypted AOF layout version:
/// `[magic: 4B][version=7: 1B][flags=1: 1B][shard_id: 2B LE][salt: 16B]`.
pub(crate) const VERSION_SHARD_BOUND: u8 = 7;

/// Byte length of the unencrypted header prefix: `[magic: 4B][version: 1B][flags: 1B]`.
pub(crate) const HEADER_LEN: usize = 6;

/// Byte length of a legacy (v6) encrypted file header: `[magic: 4B][version: 1B][flags: 1B][salt: 16B]`.
#[cfg(feature = "encryption")]
pub(crate) const ENCRYPTED_HEADER_LEN: usize = HEADER_LEN + crate::encryption::SALT_SIZE;

/// Byte length of a shard-bound (v7) encrypted AOF header:
/// `[magic: 4B][version: 1B][flags: 1B][shard_id: 2B][salt: 16B]`.
#[cfg(feature = "encryption")]
pub(crate) const SHARD_BOUND_ENCRYPTED_HEADER_LEN: usize =
    HEADER_LEN + 2 + crate::encryption::SALT_SIZE;

/// Maximum AOF header byte length across supported versions in this build.
#[cfg(feature = "encryption")]
pub(crate) const MAX_AOF_HEADER_LEN: usize = SHARD_BOUND_ENCRYPTED_HEADER_LEN;
/// Maximum AOF header byte length across supported versions in this build.
#[cfg(not(feature = "encryption"))]
pub(crate) const MAX_AOF_HEADER_LEN: usize = HEADER_LEN;

/// Byte length of a frame header: `[len: 4B][!len: 4B]`.
const FRAME_HEADER_LEN: usize = 8;

/// Byte length of a frame's trailing CRC32.
const FRAME_CRC_LEN: usize = 4;

/// Header flag: frame bodies are encrypted.
const FLAG_ENCRYPTED: u8 = 1;

/// Maximum sealing overhead reserved below `MAX_FRAME_LEN` (nonce + AEAD tag + margin).
const MAX_SEAL_OVERHEAD: usize = 64;

/// Maximum permitted frame body length (513 MiB: one 512 MiB field plus
/// record and encryption overhead).
pub(crate) const MAX_FRAME_LEN: usize = format::MAX_FIELD_LEN + 1024 * 1024;

/// Maximum number of encrypted frames permitted under a single derived file
/// subkey (NIST SP 800-38D caps random-nonce AES-GCM at 2^32 invocations;
/// 2^30 keeps the birthday nonce-collision probability below 2^-37).
pub const MAX_ENCRYPTED_FRAMES: u64 = 1 << 30;

/// Soft frame threshold at which callers should rewrite/rekey an encrypted
/// file with a fresh salt before hitting [`MAX_ENCRYPTED_FRAMES`].
pub const REKEY_THRESHOLD_FRAMES: u64 = 1 << 29;

/// The key for encrypted files. A type with no values in builds without
/// the `encryption` feature, so code can take an `Option<&Key>` either way.
#[cfg(feature = "encryption")]
pub(crate) use crate::encryption::EncryptionKey as Key;
#[cfg(not(feature = "encryption"))]
#[derive(Debug, Clone)]
pub(crate) enum Key {}

/// How a file's frame bodies are encoded.
pub(crate) enum Codec {
    Plain,
    #[cfg(feature = "encryption")]
    Encrypted {
        /// Boxed: the cipher's key schedule is large.
        cipher: Box<crate::encryption::FileCipher>,
        /// Position of the next frame in the file.
        next: u64,
    },
    /// The existing file cannot be appended to (format mismatch, wrong shard,
    /// or torn tail) and must be rewritten via `truncate` first. Refuses any
    /// seal or open call so an encrypted writer can never degrade to plaintext.
    LockedNeedsRewrite,
}

impl Codec {
    pub(crate) fn is_encrypted(&self) -> bool {
        #[cfg(feature = "encryption")]
        {
            matches!(self, Codec::Encrypted { .. })
        }
        #[cfg(not(feature = "encryption"))]
        {
            false
        }
    }

    /// Returns `true` when an encrypted file has reached
    /// [`REKEY_THRESHOLD_FRAMES`] and should be rewritten with a fresh salt.
    /// Always `false` for plaintext codecs.
    pub fn needs_rekey(&self) -> bool {
        #[cfg(feature = "encryption")]
        {
            matches!(
                self,
                Codec::Encrypted { next, .. } if *next >= REKEY_THRESHOLD_FRAMES
            )
        }
        #[cfg(not(feature = "encryption"))]
        {
            false
        }
    }

    /// Returns the next encrypted frame position (0 for plaintext/locked codecs).
    /// Paired with [`rewind_to`](Self::rewind_to) to roll back multi-record
    /// encoding into a pending buffer if a later record fails.
    pub(crate) fn position(&self) -> u64 {
        #[cfg(feature = "encryption")]
        {
            match self {
                Codec::Encrypted { next, .. } => *next,
                Codec::Plain | Codec::LockedNeedsRewrite => 0,
            }
        }
        #[cfg(not(feature = "encryption"))]
        {
            0
        }
    }

    /// Rewinds the encrypted frame position to a snapshot captured by
    /// [`position`](Self::position) before a failed multi-record write.
    pub(crate) fn rewind_to(&mut self, pos: u64) {
        #[cfg(feature = "encryption")]
        {
            if let Codec::Encrypted { next, .. } = self {
                *next = pos;
            }
        }
        #[cfg(not(feature = "encryption"))]
        {
            let _ = pos;
        }
    }

    #[cfg(all(test, feature = "encryption"))]
    pub(crate) fn set_next_for_test(&mut self, value: u64) {
        if let Codec::Encrypted { next, .. } = self {
            *next = value;
        }
    }

    #[cfg(feature = "encryption")]
    fn encrypted(cipher: crate::encryption::FileCipher) -> Self {
        Codec::Encrypted {
            cipher: Box::new(cipher),
            next: 0,
        }
    }

    fn check_plain_len(len: usize) -> Result<(), FormatError> {
        if len > MAX_FRAME_LEN - MAX_SEAL_OVERHEAD {
            return Err(FormatError::InvalidData(format!(
                "record of {len} bytes is too long for a frame"
            )));
        }
        Ok(())
    }

    /// Appends the sealed body for `plain` directly into `out`.
    ///
    /// Fails without advancing the frame position when `plain` is too long,
    /// the codec is locked, the encrypted frame limit is reached, or encryption
    /// fails.
    #[cfg(feature = "encryption")]
    pub(crate) fn seal_append(
        &mut self,
        plain: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), FormatError> {
        Self::check_plain_len(plain.len())?;
        match self {
            Codec::Plain => {
                out.extend_from_slice(plain);
                Ok(())
            }
            Codec::Encrypted { cipher, next } => {
                if *next >= MAX_ENCRYPTED_FRAMES {
                    return Err(FormatError::Encryption(
                        "encrypted file reached maximum frame limit; rewrite/rekey required".into(),
                    ));
                }
                cipher.encrypt_into(*next, plain, out)?;
                *next += 1;
                Ok(())
            }
            Codec::LockedNeedsRewrite => Err(FormatError::InvalidData(
                "AOF requires rewrite before further writes".into(),
            )),
        }
    }

    /// Encodes `plain` as a frame body.
    ///
    /// For plaintext files this borrows `plain` directly without copying.
    /// For encrypted files it encrypts into `scratch` (clearing it first)
    /// and returns a slice of `scratch`.
    pub(crate) fn seal_with_scratch<'a>(
        &mut self,
        plain: &'a [u8],
        scratch: &'a mut Vec<u8>,
    ) -> Result<&'a [u8], FormatError> {
        Self::check_plain_len(plain.len())?;
        match self {
            Codec::Plain => {
                let _ = scratch;
                Ok(plain)
            }
            #[cfg(feature = "encryption")]
            Codec::Encrypted { cipher, next } => {
                if *next >= MAX_ENCRYPTED_FRAMES {
                    return Err(FormatError::Encryption(
                        "encrypted file reached maximum frame limit; rewrite/rekey required".into(),
                    ));
                }
                scratch.clear();
                cipher.encrypt_into(*next, plain, scratch)?;
                *next += 1;
                Ok(scratch.as_slice())
            }
            Codec::LockedNeedsRewrite => Err(FormatError::InvalidData(
                "AOF requires rewrite before further writes".into(),
            )),
        }
    }

    /// Decodes the next frame body in place back into the record or entry bytes.
    pub(crate) fn open<'a>(&mut self, body: &'a mut [u8]) -> Result<&'a [u8], FormatError> {
        match self {
            Codec::Plain => Ok(body),
            #[cfg(feature = "encryption")]
            Codec::Encrypted { cipher, next } => {
                let plain = cipher.decrypt_in_place(*next, body)?;
                *next += 1;
                Ok(plain)
            }
            Codec::LockedNeedsRewrite => Err(FormatError::InvalidData(
                "file requires rewrite before further reads".into(),
            )),
        }
    }

    /// Reads past the frames left in `r` so the next frame sealed follows them.
    /// Used to append to an existing file.
    ///
    /// Returns `Ok(true)` if the file ended cleanly on a frame boundary
    /// (`Frame::End`), or `Ok(false)` if a torn tail (`Frame::Torn`) was found.
    pub(crate) fn skip_frames(&mut self, r: &mut impl Read) -> Result<bool, FormatError> {
        let mut scratch = Vec::new();
        loop {
            match read_frame(r, &mut scratch)? {
                (Frame::Body, _) =>
                {
                    #[cfg(feature = "encryption")]
                    if let Codec::Encrypted { next, .. } = self {
                        *next = next.saturating_add(1);
                    }
                }
                (Frame::End, _) => return Ok(true),
                (Frame::Torn, _) => return Ok(false),
            }
        }
    }
}

/// The v6 header fields before the salt, which an encrypted file's key is
/// bound to.
#[cfg(feature = "encryption")]
fn bound_header(magic: &[u8; 4], version: u8, flags: u8) -> [u8; HEADER_LEN] {
    let [a, b, c, d] = *magic;
    [a, b, c, d, version, flags]
}

/// The v7 shard-bound AOF header fields before the salt:
/// `[magic: 4B][version=7: 1B][flags=1: 1B][shard_id: 2B LE]`.
#[cfg(feature = "encryption")]
fn bound_shard_header(
    magic: &[u8; 4],
    version: u8,
    flags: u8,
    shard_id: u16,
) -> [u8; HEADER_LEN + 2] {
    let [a, b, c, d] = *magic;
    let [s0, s1] = shard_id.to_le_bytes();
    [a, b, c, d, version, flags, s0, s1]
}

/// Writes a v6 header for a new file and returns the codec for its frames.
/// With a key, the file is encrypted under a fresh salt.
pub(crate) fn write_header(
    out: &mut Vec<u8>,
    magic: &[u8; 4],
    key: Option<&Key>,
) -> Result<Codec, FormatError> {
    write_header_with_shard(out, magic, key, None)
}

/// Writes a header for a new file and returns the codec for its frames.
///
/// When both `key` and `shard_id` are `Some`, writes a v7 shard-bound encrypted
/// AOF header (`[magic: 4B][7][1][shard_id: 2B LE][salt: 16B]`) and binds
/// `shard_id` into the HKDF key derivation info.
pub(crate) fn write_header_with_shard(
    out: &mut Vec<u8>,
    magic: &[u8; 4],
    key: Option<&Key>,
    #[allow(unused_variables)] shard_id: Option<u16>,
) -> Result<Codec, FormatError> {
    match key {
        None => {
            out.extend_from_slice(magic);
            out.push(VERSION);
            out.push(0);
            Ok(Codec::Plain)
        }
        #[cfg(feature = "encryption")]
        Some(key) => {
            if let Some(sid) = shard_id {
                debug_assert_eq!(magic, format::AOF_MAGIC);
                out.extend_from_slice(magic);
                out.push(VERSION_SHARD_BOUND);
                out.push(FLAG_ENCRYPTED);
                out.extend_from_slice(&sid.to_le_bytes());
                let header = bound_shard_header(magic, VERSION_SHARD_BOUND, FLAG_ENCRYPTED, sid);
                Ok(Codec::encrypted(key.write_new_file_salt(out, &header)?))
            } else {
                out.extend_from_slice(magic);
                out.push(VERSION);
                out.push(FLAG_ENCRYPTED);
                let header = bound_header(magic, VERSION, FLAG_ENCRYPTED);
                Ok(Codec::encrypted(key.write_new_file_salt(out, &header)?))
            }
        }
        #[cfg(not(feature = "encryption"))]
        Some(never) => match *never {},
    }
}

/// Reads a file header and returns the codec and header byte length.
///
/// An encrypted file requires `key`, and with a key only encrypted files are
/// accepted so a plaintext file cannot be substituted in the data directory.
pub(crate) fn read_header(
    r: &mut impl Read,
    magic: &[u8; 4],
    key: Option<&Key>,
) -> Result<(Codec, usize), FormatError> {
    let (codec, len, _) = read_header_with_shard(r, magic, key, None)?;
    Ok((codec, len))
}

/// Reads a file header and returns `(codec, header_len, file_shard_id)`.
///
/// For v7 shard-bound encrypted AOF headers, verifies `file_shard_id` matches
/// `expected_shard_id` (when supplied) and binds it into the HKDF subkey.
/// Legacy v6 encrypted AOF headers remain readable and return `None` as
/// `file_shard_id`.
pub(crate) fn read_header_with_shard(
    r: &mut impl Read,
    magic: &[u8; 4],
    #[allow(unused_variables)] key: Option<&Key>,
    #[allow(unused_variables)] expected_shard_id: Option<u16>,
) -> Result<(Codec, usize, Option<u16>), FormatError> {
    let mut found = [0u8; 4];
    format::read_exact(r, &mut found)?;
    if &found != magic {
        return Err(FormatError::InvalidMagic);
    }
    let version = format::read_u8(r)?;
    let is_shard_bound = match version {
        VERSION => false,
        VERSION_SHARD_BOUND if magic == format::AOF_MAGIC => true,
        _ => return Err(FormatError::UnsupportedVersion(version)),
    };
    let flags = format::read_u8(r)?;
    if flags & !FLAG_ENCRYPTED != 0 {
        return Err(FormatError::InvalidData(format!(
            "unknown header flags {flags:#04x}"
        )));
    }
    let encrypted = flags & FLAG_ENCRYPTED != 0;
    match (is_shard_bound, encrypted, key) {
        (false, false, None) => Ok((Codec::Plain, HEADER_LEN, None)),
        (_, false, Some(_)) => Err(FormatError::NotEncrypted),
        (true, false, None) => Err(FormatError::InvalidData(
            "shard-bound AOF header must be encrypted".into(),
        )),
        (_, true, None) => Err(FormatError::EncryptionRequired),
        #[cfg(feature = "encryption")]
        (false, true, Some(key)) => {
            let header = bound_header(&found, version, flags);
            Ok((
                Codec::encrypted(key.read_file_cipher(r, &header)?),
                ENCRYPTED_HEADER_LEN,
                None,
            ))
        }
        #[cfg(feature = "encryption")]
        (true, true, Some(key)) => {
            let file_shard_id = format::read_u16(r)?;
            if let Some(expected) = expected_shard_id {
                if file_shard_id != expected {
                    return Err(FormatError::InvalidData(format!(
                        "AOF shard_id {file_shard_id} does not match expected {expected}"
                    )));
                }
            }
            let header = bound_shard_header(&found, version, flags, file_shard_id);
            Ok((
                Codec::encrypted(key.read_file_cipher(r, &header)?),
                SHARD_BOUND_ENCRYPTED_HEADER_LEN,
                Some(file_shard_id),
            ))
        }
        #[cfg(not(feature = "encryption"))]
        (_, true, Some(never)) => match *never {},
    }
}

/// Appends one frame to `out`, writing its body directly in place via `write_body`.
///
/// If `write_body` fails or produces more than [`MAX_FRAME_LEN`] bytes, `out` is
/// truncated back to its original length.
pub(crate) fn write_frame_with<F>(out: &mut Vec<u8>, write_body: F) -> Result<(), FormatError>
where
    F: FnOnce(&mut Vec<u8>) -> Result<(), FormatError>,
{
    let frame_start = out.len();
    out.extend_from_slice(&[0u8; FRAME_HEADER_LEN]);
    let body_start = out.len();
    if let Err(e) = write_body(out) {
        out.truncate(frame_start);
        return Err(e);
    }
    let body_len = out.len() - body_start;
    if body_len > MAX_FRAME_LEN {
        out.truncate(frame_start);
        return Err(FormatError::InvalidData(format!(
            "record of {body_len} bytes exceeds max frame length {MAX_FRAME_LEN}"
        )));
    }
    let Ok(len) = u32::try_from(body_len) else {
        out.truncate(frame_start);
        return Err(FormatError::InvalidData(format!(
            "record of {body_len} bytes exceeds u32::MAX"
        )));
    };
    out[frame_start..frame_start + 4].copy_from_slice(&len.to_le_bytes());
    out[frame_start + 4..frame_start + FRAME_HEADER_LEN].copy_from_slice(&(!len).to_le_bytes());
    let crc = format::crc32(&out[body_start..]);
    out.extend_from_slice(&crc.to_le_bytes());
    Ok(())
}

/// Writes `body` directly to `w` as one frame without an intermediate copy buffer.
pub(crate) fn write_frame_to(w: &mut impl Write, body: &[u8]) -> Result<(), FormatError> {
    if body.len() > MAX_FRAME_LEN {
        return Err(FormatError::InvalidData(format!(
            "record of {} bytes exceeds max frame length {MAX_FRAME_LEN}",
            body.len()
        )));
    }
    let len = u32::try_from(body.len()).map_err(|_| {
        FormatError::InvalidData(format!("record of {} bytes exceeds u32::MAX", body.len()))
    })?;
    let mut head = [0u8; FRAME_HEADER_LEN];
    head[..4].copy_from_slice(&len.to_le_bytes());
    head[4..].copy_from_slice(&(!len).to_le_bytes());
    w.write_all(&head)?;
    w.write_all(body)?;
    w.write_all(&format::crc32(body).to_le_bytes())?;
    Ok(())
}

/// What [`read_frame`] found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Frame {
    /// A whole frame's body was read into the caller's buffer.
    Body,
    /// The end of the file, at a frame boundary.
    End,
    /// The rest of the file is part of one frame or zeros, as a crash
    /// while appending leaves it.
    Torn,
}

/// Reads the next frame into `body` (clearing `body` first).
///
/// Returns `(Frame::Body, consumed)` where `consumed` is the exact on-disk
/// byte length of the frame (`8 + body.len() + 4`), or `(Frame::End | Frame::Torn, 0)`.
pub(crate) fn read_frame(
    r: &mut impl Read,
    body: &mut Vec<u8>,
) -> Result<(Frame, usize), FormatError> {
    body.clear();
    let mut head = [0u8; FRAME_HEADER_LEN];
    let got = read_up_to(r, &mut head)?;
    if got == 0 {
        return Ok((Frame::End, 0));
    }
    if got < head.len() {
        return Ok((Frame::Torn, 0));
    }
    let [b0, b1, b2, b3, c0, c1, c2, c3] = head;
    let len = u32::from_le_bytes([b0, b1, b2, b3]);
    let check = u32::from_le_bytes([c0, c1, c2, c3]);
    if check != !len {
        if is_zero_truncated_header(&head) && rest_zeros(r)?.0 {
            return Ok((Frame::Torn, 0));
        }
        return Err(FormatError::InvalidData(
            "frame length failed its check".into(),
        ));
    }

    let len_usize = usize::try_from(len).map_err(|_| {
        FormatError::InvalidData(format!("frame length {len} exceeds platform usize"))
    })?;
    if len_usize > MAX_FRAME_LEN {
        return Err(FormatError::InvalidData(format!(
            "frame length {len_usize} exceeds maximum of {MAX_FRAME_LEN}"
        )));
    }
    // Reserve gradually so a torn frame with a large valid length does not
    // allocate it all upfront.
    body.reserve(len_usize.min(64 * 1024));
    r.by_ref().take(u64::from(len)).read_to_end(body)?;
    if body.len() < len_usize {
        body.clear();
        return Ok((Frame::Torn, 0));
    }
    let mut crc = [0u8; FRAME_CRC_LEN];
    if read_up_to(r, &mut crc)? < crc.len() {
        body.clear();
        return Ok((Frame::Torn, 0));
    }
    if let Err(err) = format::verify_crc32(body, u32::from_le_bytes(crc)) {
        // A crash mid-append on a filesystem that preallocates zero-filled
        // blocks can leave a valid header followed by a partially written body
        // whose tail, CRC, and remaining bytes to EOF are all zero.
        let (tail_all_zero, extra_zeros) = rest_zeros(r)?;
        let looks_like_zeroed_block = (crc == [0; FRAME_CRC_LEN]
            && (extra_zeros > 0 || body.ends_with(&[0])))
            || (extra_zeros > 0 && crc[FRAME_CRC_LEN - 1] == 0);
        if tail_all_zero && looks_like_zeroed_block {
            body.clear();
            return Ok((Frame::Torn, 0));
        }
        body.clear();
        return Err(err);
    }
    let consumed = FRAME_HEADER_LEN
        .checked_add(len_usize)
        .and_then(|n| n.checked_add(FRAME_CRC_LEN))
        .ok_or_else(|| FormatError::InvalidData("frame byte length overflow".into()))?;
    Ok((Frame::Body, consumed))
}

/// Returns `true` if `head` is a prefix of a valid `[len][!len]` header padded
/// with zeros through byte 8, as happens when a crash cuts off a write
/// mid-header and the filesystem zero-fills the rest of the block.
fn is_zero_truncated_header(head: &[u8; FRAME_HEADER_LEN]) -> bool {
    let len = u32::from_le_bytes([head[0], head[1], head[2], head[3]]);
    let expected_check = (!len).to_le_bytes();
    for cut in 0..FRAME_HEADER_LEN {
        if head[cut..].iter().all(|&b| b == 0) && (4..cut).all(|i| head[i] == expected_check[i - 4])
        {
            return true;
        }
    }
    false
}

/// Fills `buf` as far as the input allows and returns how many bytes it read.
fn read_up_to(r: &mut impl Read, buf: &mut [u8]) -> Result<usize, FormatError> {
    let mut filled = 0;
    while filled < buf.len() {
        match r.read(&mut buf[filled..]) {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e.into()),
        }
    }
    Ok(filled)
}

/// Reads the remainder of `r` and returns `(all_zero, zero_byte_count)`.
/// Stops early with `(false, 0)` on the first non-zero byte.
fn rest_zeros(r: &mut impl Read) -> Result<(bool, u64), FormatError> {
    let mut buf = [0u8; 4096];
    let mut total = 0u64;
    loop {
        let n = read_up_to(r, &mut buf)?;
        if buf[..n].iter().any(|&b| b != 0) {
            return Ok((false, 0));
        }
        total = total.saturating_add(n as u64);
        if n < buf.len() {
            return Ok((true, total));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, PartialEq, Eq)]
    enum ReadResult {
        Body(Vec<u8>),
        End,
        Torn,
    }

    fn frames(bodies: &[&[u8]]) -> Vec<u8> {
        let mut out = Vec::new();
        for body in bodies {
            write_frame_to(&mut out, body).unwrap();
        }
        out
    }

    fn read_all(mut data: &[u8]) -> Result<(Vec<ReadResult>, usize), FormatError> {
        let mut found = Vec::new();
        let mut total_consumed = 0;
        let mut buf = Vec::new();
        loop {
            let (kind, consumed) = read_frame(&mut data, &mut buf)?;
            total_consumed += consumed;
            match kind {
                Frame::Body => found.push(ReadResult::Body(buf.clone())),
                Frame::End => {
                    found.push(ReadResult::End);
                    return Ok((found, total_consumed));
                }
                Frame::Torn => {
                    found.push(ReadResult::Torn);
                    return Ok((found, total_consumed));
                }
            }
        }
    }

    fn body(b: &[u8]) -> ReadResult {
        ReadResult::Body(b.to_vec())
    }

    #[test]
    fn frames_round_trip() {
        let data = frames(&[b"one", b"", b"three"]);
        let (found, consumed) = read_all(&data).unwrap();
        assert_eq!(
            found,
            [body(b"one"), body(b""), body(b"three"), ReadResult::End]
        );
        assert_eq!(consumed, data.len());
    }

    #[test]
    fn every_cut_of_the_last_frame_reads_as_torn() {
        let data = frames(&[b"first", b"second"]);
        let first_len = frames(&[b"first"]).len();
        for cut in first_len + 1..data.len() {
            let (found, consumed) = read_all(&data[..cut]).unwrap();
            assert_eq!(found, [body(b"first"), ReadResult::Torn], "cut at {cut}");
            assert_eq!(consumed, first_len, "consumed at cut {cut}");
        }
    }

    #[test]
    fn a_zeroed_tail_reads_as_torn() {
        let mut data = frames(&[b"first"]);
        let first_len = data.len();
        data.extend_from_slice(&[0; 100]);
        let (found, consumed) = read_all(&data).unwrap();
        assert_eq!(found, [body(b"first"), ReadResult::Torn]);
        assert_eq!(consumed, first_len);
    }

    #[test]
    fn a_damaged_length_is_an_error_not_a_torn_tail() {
        // a length that claims more than the file holds must not cut off
        // the frames after it
        let mut data = frames(&[b"first", b"second", b"third"]);
        let second = frames(&[b"first"]).len();
        data[second + 3] = 0x7f;
        assert!(read_all(&data).is_err());
    }

    #[test]
    fn a_frame_longer_than_a_field_is_read_not_refused() {
        // a header for a frame past MAX_FIELD_LEN, cut short: it reads as
        // a torn tail, without allocating the whole length
        let len = format::MAX_FIELD_LEN as u32 + 1;
        let mut data = frames(&[b"first"]);
        data.extend_from_slice(&len.to_le_bytes());
        data.extend_from_slice(&(!len).to_le_bytes());
        data.extend_from_slice(b"partial body");
        assert_eq!(
            read_all(&data).unwrap().0,
            [body(b"first"), ReadResult::Torn]
        );
    }

    #[test]
    fn zeros_followed_by_data_are_an_error() {
        let mut data = frames(&[b"first"]);
        data.extend_from_slice(&[0; 8]);
        data.extend_from_slice(&frames(&[b"second"]));
        assert!(read_all(&data).is_err());
    }

    #[test]
    fn a_damaged_body_fails_its_crc() {
        let mut data = frames(&[b"first", b"second"]);
        let last = data.len() - 5;
        data[last] ^= 1;
        assert!(matches!(
            read_all(&data),
            Err(FormatError::ChecksumMismatch { .. })
        ));
    }

    #[test]
    fn header_round_trips() {
        let mut out = Vec::new();
        assert!(!write_header(&mut out, b"TEST", None)
            .unwrap()
            .is_encrypted());
        let (codec, len) = read_header(&mut out.as_slice(), b"TEST", None).unwrap();
        assert!(!codec.is_encrypted());
        assert_eq!(len, HEADER_LEN);
        assert!(matches!(
            read_header(&mut out.as_slice(), b"ELSE", None),
            Err(FormatError::InvalidMagic)
        ));
        out[4] = VERSION - 1;
        assert!(matches!(
            read_header(&mut out.as_slice(), b"TEST", None),
            Err(FormatError::UnsupportedVersion(_))
        ));
    }

    #[cfg(feature = "encryption")]
    #[test]
    fn encrypted_bodies_round_trip_and_need_the_key() {
        let key = Key::from_bytes([7; 32]);
        let mut out = Vec::new();
        let mut codec = write_header(&mut out, b"TEST", Some(&key)).unwrap();
        let mut sealed = Vec::new();
        codec.seal_append(b"secret", &mut sealed).unwrap();
        assert_ne!(sealed, b"secret");

        let (mut reopened, len) = read_header(&mut out.as_slice(), b"TEST", Some(&key)).unwrap();
        assert_eq!(len, ENCRYPTED_HEADER_LEN);
        let mut copy = sealed.clone();
        assert_eq!(reopened.open(&mut copy).unwrap(), b"secret");
        assert!(matches!(
            read_header(&mut out.as_slice(), b"TEST", None),
            Err(FormatError::EncryptionRequired)
        ));
        let wrong = Key::from_bytes([8; 32]);
        let (mut other, _) = read_header(&mut out.as_slice(), b"TEST", Some(&wrong)).unwrap();
        assert!(matches!(
            other.open(&mut sealed),
            Err(FormatError::DecryptionFailed)
        ));
    }

    #[cfg(feature = "encryption")]
    #[test]
    fn a_changed_header_makes_the_frames_unreadable() {
        let key = Key::from_bytes([7; 32]);
        let mut out = Vec::new();
        let mut codec = write_header(&mut out, b"EAOF", Some(&key)).unwrap();
        let mut sealed = Vec::new();
        codec.seal_append(b"record", &mut sealed).unwrap();

        // the same file relabeled as another type
        out[..4].copy_from_slice(b"ESNP");
        let (mut relabeled, _) = read_header(&mut out.as_slice(), b"ESNP", Some(&key)).unwrap();
        assert!(matches!(
            relabeled.open(&mut sealed),
            Err(FormatError::DecryptionFailed)
        ));
    }

    #[cfg(feature = "encryption")]
    #[test]
    fn a_key_refuses_plaintext_files() {
        let mut out = Vec::new();
        write_header(&mut out, b"TEST", None).unwrap();
        let key = Key::from_bytes([7; 32]);
        assert!(matches!(
            read_header(&mut out.as_slice(), b"TEST", Some(&key)),
            Err(FormatError::NotEncrypted)
        ));
    }

    /// Writes an encrypted file with one frame per body and returns it with
    /// the header's length.
    #[cfg(feature = "encryption")]
    fn encrypted_file(key: &Key, bodies: &[&[u8]]) -> (Vec<u8>, usize) {
        let mut out = Vec::new();
        let mut codec = write_header(&mut out, b"TEST", Some(key)).unwrap();
        let header_len = out.len();
        for body in bodies {
            write_frame_with(&mut out, |buf| codec.seal_append(body, buf)).unwrap();
        }
        (out, header_len)
    }

    #[cfg(feature = "encryption")]
    #[test]
    fn encrypted_frames_must_stay_in_place() {
        let key = Key::from_bytes([7; 32]);
        let open_all = |data: &[u8]| -> Result<Vec<Vec<u8>>, FormatError> {
            let mut r = data;
            let (mut codec, _) = read_header(&mut r, b"TEST", Some(&key))?;
            let mut found = Vec::new();
            let mut buf = Vec::new();
            while let (Frame::Body, _) = read_frame(&mut r, &mut buf)? {
                found.push(codec.open(&mut buf)?.to_vec());
            }
            Ok(found)
        };
        // equal lengths, so both frames are the same size
        let (file, header_len) = encrypted_file(&key, &[b"aaaa", b"bbbb"]);
        assert_eq!(
            open_all(&file).unwrap(),
            [b"aaaa".to_vec(), b"bbbb".to_vec()]
        );

        let (header, frames) = file.split_at(header_len);
        let (first, second) = frames.split_at(frames.len() / 2);
        for frames in [[second, first], [first, first]] {
            let changed = [header, frames[0], frames[1]].concat();
            assert!(matches!(
                open_all(&changed),
                Err(FormatError::DecryptionFailed)
            ));
        }
    }

    #[cfg(feature = "encryption")]
    #[test]
    fn skip_frames_continues_after_the_existing_frames() {
        let key = Key::from_bytes([7; 32]);
        let (mut file, _) = encrypted_file(&key, &[b"first"]);
        let mut r = file.as_slice();
        let (mut codec, _) = read_header(&mut r, b"TEST", Some(&key)).unwrap();
        assert!(codec.skip_frames(&mut r).unwrap());
        write_frame_with(&mut file, |buf| codec.seal_append(b"second", buf)).unwrap();

        let mut r = file.as_slice();
        let (mut codec, _) = read_header(&mut r, b"TEST", Some(&key)).unwrap();
        let mut found = Vec::new();
        let mut buf = Vec::new();
        while let (Frame::Body, _) = read_frame(&mut r, &mut buf).unwrap() {
            found.push(codec.open(&mut buf).unwrap().to_vec());
        }
        assert_eq!(found, [b"first".to_vec(), b"second".to_vec()]);
    }

    #[test]
    fn frame_exceeding_max_frame_len_is_rejected() {
        let len = (MAX_FRAME_LEN as u32) + 1;
        let mut data = frames(&[b"first"]);
        data.extend_from_slice(&len.to_le_bytes());
        data.extend_from_slice(&(!len).to_le_bytes());
        data.extend_from_slice(b"partial");
        assert!(matches!(read_all(&data), Err(FormatError::InvalidData(_))));
    }

    #[test]
    fn zero_truncated_header_and_zeroed_block_body_read_as_torn() {
        // Case 1: partial 4B len + 4B zeros + trailing zeros
        let mut data = frames(&[b"first"]);
        let first_len = data.len();
        data.extend_from_slice(&42u32.to_le_bytes());
        data.extend_from_slice(&[0u8; 64]);
        let (found, consumed) = read_all(&data).unwrap();
        assert_eq!(found, [body(b"first"), ReadResult::Torn]);
        assert_eq!(consumed, first_len);

        // Case 2: 6 bytes of header written + 2 zero bytes + trailing zeros
        let mut data = frames(&[b"first"]);
        let len = 42u32;
        data.extend_from_slice(&len.to_le_bytes());
        data.extend_from_slice(&(!len).to_le_bytes()[..2]);
        data.extend_from_slice(&[0u8; 66]);
        let (found, consumed) = read_all(&data).unwrap();
        assert_eq!(found, [body(b"first"), ReadResult::Torn]);
        assert_eq!(consumed, first_len);

        // Case 3: block-straddling frame where second half of body + CRC + rest of block are zeros
        let payload = vec![b'x'; 5000];
        let mut data = frames(&[b"first", &payload]);
        // Simulate a 4096-byte block cut inside the second frame's body
        let zero_from = first_len + 4096;
        data[zero_from..].fill(0);
        data.extend_from_slice(&[0u8; 512]);
        let (found, consumed) = read_all(&data).unwrap();
        assert_eq!(found, [body(b"first"), ReadResult::Torn]);
        assert_eq!(consumed, first_len);

        // Case 4: block-straddling cut mid-CRC with trailing zeros
        let mut data = frames(&[b"first", b"second"]);
        let last = data.len();
        data[last - 2..last].fill(0);
        data.extend_from_slice(&[0u8; 512]);
        let (found, consumed) = read_all(&data).unwrap();
        assert_eq!(found, [body(b"first"), ReadResult::Torn]);
        assert_eq!(consumed, first_len);
    }

    #[test]
    fn skip_frames_detects_torn_tail_for_plain_codec() {
        let mut data = frames(&[b"first", b"second"]);
        data.truncate(data.len() - 3);
        let mut r = data.as_slice();
        let mut codec = Codec::Plain;
        assert!(!codec.skip_frames(&mut r).unwrap());
    }

    #[cfg(feature = "encryption")]
    #[test]
    fn encrypted_frame_limit_and_rekey_threshold_enforced() {
        let key = Key::from_bytes([9; 32]);
        let mut out = Vec::new();
        let mut codec = write_header(&mut out, b"TEST", Some(&key)).unwrap();

        assert!(!codec.needs_rekey());
        codec.set_next_for_test(REKEY_THRESHOLD_FRAMES - 1);
        assert!(!codec.needs_rekey());

        let mut sealed = Vec::new();
        codec.seal_append(b"at threshold", &mut sealed).unwrap();
        assert!(codec.needs_rekey());

        codec.set_next_for_test(MAX_ENCRYPTED_FRAMES - 1);
        sealed.clear();
        codec.seal_append(b"last allowed", &mut sealed).unwrap();

        // Both seal_append and seal_with_scratch refuse once MAX_ENCRYPTED_FRAMES is reached.
        let mut scratch = Vec::new();
        assert!(matches!(
            codec.seal_append(b"over limit", &mut sealed),
            Err(FormatError::Encryption(_))
        ));
        assert!(matches!(
            codec.seal_with_scratch(b"over limit", &mut scratch),
            Err(FormatError::Encryption(_))
        ));
    }

    #[cfg(feature = "encryption")]
    #[test]
    fn shard_bound_aof_header_rejects_wrong_shard_and_tampering() {
        let key = Key::from_bytes([11; 32]);
        let mut file = Vec::new();
        let mut codec =
            write_header_with_shard(&mut file, format::AOF_MAGIC, Some(&key), Some(2)).unwrap();
        assert_eq!(file.len(), SHARD_BOUND_ENCRYPTED_HEADER_LEN);
        write_frame_with(&mut file, |buf| codec.seal_append(b"payload", buf)).unwrap();

        // Matching shard succeeds.
        let mut r = file.as_slice();
        let (mut dec, len, sid) =
            read_header_with_shard(&mut r, format::AOF_MAGIC, Some(&key), Some(2)).unwrap();
        assert_eq!(len, SHARD_BOUND_ENCRYPTED_HEADER_LEN);
        assert_eq!(sid, Some(2));
        let mut buf = Vec::new();
        assert_eq!(read_frame(&mut r, &mut buf).unwrap().0, Frame::Body);
        assert_eq!(dec.open(&mut buf).unwrap(), b"payload");

        // Wrong expected shard is rejected immediately at the header.
        assert!(matches!(
            read_header_with_shard(&mut file.as_slice(), format::AOF_MAGIC, Some(&key), Some(3)),
            Err(FormatError::InvalidData(_))
        ));

        // Tampering the header shard_id bytes from 2 to 3 breaks HKDF subkey derivation.
        let mut tampered = file.clone();
        tampered[6..8].copy_from_slice(&3u16.to_le_bytes());
        let mut r = tampered.as_slice();
        let (mut dec, _, sid) =
            read_header_with_shard(&mut r, format::AOF_MAGIC, Some(&key), Some(3)).unwrap();
        assert_eq!(sid, Some(3));
        assert_eq!(read_frame(&mut r, &mut buf).unwrap().0, Frame::Body);
        assert!(matches!(
            dec.open(&mut buf),
            Err(FormatError::DecryptionFailed)
        ));

        // Downgrading v7 to v6 by stripping the 2-byte shard_id also fails AEAD.
        let mut downgraded = Vec::new();
        downgraded.extend_from_slice(&file[..4]);
        downgraded.push(VERSION);
        downgraded.push(FLAG_ENCRYPTED);
        downgraded.extend_from_slice(&file[8..]);
        let mut r = downgraded.as_slice();
        let (mut dec, _, sid) =
            read_header_with_shard(&mut r, format::AOF_MAGIC, Some(&key), Some(2)).unwrap();
        assert_eq!(sid, None);
        assert_eq!(read_frame(&mut r, &mut buf).unwrap().0, Frame::Body);
        assert!(matches!(
            dec.open(&mut buf),
            Err(FormatError::DecryptionFailed)
        ));
    }

    #[test]
    fn locked_codec_refuses_seal_and_open() {
        let mut codec = Codec::LockedNeedsRewrite;
        let mut scratch = Vec::new();
        assert!(matches!(
            codec.seal_with_scratch(b"hi", &mut scratch),
            Err(FormatError::InvalidData(_))
        ));
        let mut body = b"hi".to_vec();
        assert!(matches!(
            codec.open(&mut body),
            Err(FormatError::InvalidData(_))
        ));
    }
}
