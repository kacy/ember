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

/// The file layout version. Files in any other layout are refused.
pub(crate) const VERSION: u8 = 6;

/// Byte length of the unencrypted header prefix: `[magic: 4B][version: 1B][flags: 1B]`.
pub(crate) const HEADER_LEN: usize = 6;

/// Byte length of an encrypted file header: `[magic: 4B][version: 1B][flags: 1B][salt: 16B]`.
#[cfg(feature = "encryption")]
pub(crate) const ENCRYPTED_HEADER_LEN: usize = HEADER_LEN + crate::encryption::SALT_SIZE;

/// Byte length of a frame header: `[len: 4B][!len: 4B]`.
const FRAME_HEADER_LEN: usize = 8;

/// Byte length of a frame's trailing CRC32.
const FRAME_CRC_LEN: usize = 4;

/// Header flag: frame bodies are encrypted.
const FLAG_ENCRYPTED: u8 = 1;

/// Maximum sealing overhead reserved below `u32::MAX` (nonce + AEAD tag + margin).
const MAX_SEAL_OVERHEAD: usize = 64;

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
}

impl Codec {
    pub(crate) fn is_encrypted(&self) -> bool {
        !matches!(self, Codec::Plain)
    }

    #[cfg(feature = "encryption")]
    fn encrypted(cipher: crate::encryption::FileCipher) -> Self {
        Codec::Encrypted {
            cipher: Box::new(cipher),
            next: 0,
        }
    }

    fn check_plain_len(len: usize) -> Result<(), FormatError> {
        if len > u32::MAX as usize - MAX_SEAL_OVERHEAD {
            return Err(FormatError::InvalidData(format!(
                "record of {len} bytes is too long for a frame"
            )));
        }
        Ok(())
    }

    /// Appends the sealed body for `plain` directly into `out`.
    ///
    /// Fails without advancing the frame position when `plain` is too long
    /// or encryption fails.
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
                cipher.encrypt_into(*next, plain, out)?;
                *next += 1;
                Ok(())
            }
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
                scratch.clear();
                cipher.encrypt_into(*next, plain, scratch)?;
                *next += 1;
                Ok(scratch.as_slice())
            }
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
        }
    }

    /// Reads past the frames left in `r` so the next frame sealed follows them.
    /// Used to append to an existing file.
    pub(crate) fn skip_frames(&mut self, r: &mut impl Read) -> Result<(), FormatError> {
        #[cfg(feature = "encryption")]
        if let Codec::Encrypted { next, .. } = self {
            let mut scratch = Vec::new();
            while let (Frame::Body, _) = read_frame(r, &mut scratch)? {
                *next += 1;
            }
        }
        #[cfg(not(feature = "encryption"))]
        let _ = r;
        Ok(())
    }
}

/// The header fields before the salt, which an encrypted file's key is
/// bound to.
#[cfg(feature = "encryption")]
fn bound_header(magic: &[u8; 4], version: u8, flags: u8) -> [u8; HEADER_LEN] {
    let [a, b, c, d] = *magic;
    [a, b, c, d, version, flags]
}

/// Writes a header for a new file and returns the codec for its frames.
/// With a key, the file is encrypted under a fresh salt.
pub(crate) fn write_header(
    out: &mut Vec<u8>,
    magic: &[u8; 4],
    key: Option<&Key>,
) -> Result<Codec, FormatError> {
    out.extend_from_slice(magic);
    out.push(VERSION);
    match key {
        None => {
            out.push(0);
            Ok(Codec::Plain)
        }
        #[cfg(feature = "encryption")]
        Some(key) => {
            out.push(FLAG_ENCRYPTED);
            let header = bound_header(magic, VERSION, FLAG_ENCRYPTED);
            Ok(Codec::encrypted(key.write_new_file_salt(out, &header)?))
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
    #[allow(unused_variables)] key: Option<&Key>,
) -> Result<(Codec, usize), FormatError> {
    let mut found = [0u8; 4];
    format::read_exact(r, &mut found)?;
    if &found != magic {
        return Err(FormatError::InvalidMagic);
    }
    let version = format::read_u8(r)?;
    if version != VERSION {
        return Err(FormatError::UnsupportedVersion(version));
    }
    let flags = format::read_u8(r)?;
    if flags & !FLAG_ENCRYPTED != 0 {
        return Err(FormatError::InvalidData(format!(
            "unknown header flags {flags:#04x}"
        )));
    }
    match (flags & FLAG_ENCRYPTED != 0, key) {
        (false, None) => Ok((Codec::Plain, HEADER_LEN)),
        (false, Some(_)) => Err(FormatError::NotEncrypted),
        (true, None) => Err(FormatError::EncryptionRequired),
        #[cfg(feature = "encryption")]
        (true, Some(key)) => {
            let header = bound_header(&found, version, flags);
            Ok((
                Codec::encrypted(key.read_file_cipher(r, &header)?),
                ENCRYPTED_HEADER_LEN,
            ))
        }
        #[cfg(not(feature = "encryption"))]
        (true, Some(never)) => match *never {},
    }
}

/// Appends one frame to `out`, writing its body directly in place via `write_body`.
///
/// If `write_body` fails or produces more than `u32::MAX` bytes, `out` is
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
        if head == [0; FRAME_HEADER_LEN] && rest_is_zero(r)? {
            return Ok((Frame::Torn, 0));
        }
        return Err(FormatError::InvalidData(
            "frame length failed its check".into(),
        ));
    }

    // Writers accept any u32 length, so reading must too. Reserve gradually
    // so a torn frame with a huge length does not allocate it all upfront.
    let len_usize = len as usize;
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
    format::verify_crc32(body, u32::from_le_bytes(crc))?;
    Ok((Frame::Body, FRAME_HEADER_LEN + len_usize + FRAME_CRC_LEN))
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

/// Whether everything left in `r` is zero bytes.
fn rest_is_zero(r: &mut impl Read) -> Result<bool, FormatError> {
    let mut buf = [0u8; 4096];
    loop {
        let n = read_up_to(r, &mut buf)?;
        if buf[..n].iter().any(|&b| b != 0) {
            return Ok(false);
        }
        if n < buf.len() {
            return Ok(true);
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
        codec.skip_frames(&mut r).unwrap();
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
}
