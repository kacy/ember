//! Encryption at rest using AES-256-GCM.
//!
//! Each record (AOF or snapshot entry) is encrypted independently with a
//! random 12-byte nonce. AES-GCM provides authenticated encryption: a
//! tampered ciphertext is detected immediately rather than producing garbage.
//!
//! Each encrypted file's header holds a random salt, and its records are
//! encrypted with a key derived from the master key and that salt. Random
//! nonces stay far from GCM's collision limits because no key encrypts more
//! than one file, and a record copied from one file into another fails to
//! decrypt. Each record is also authenticated with its position in the file,
//! so records can't be reordered, repeated or removed from the middle.
//!
//! Encryption can't detect a file cut short after a whole record, which
//! looks the same as a crash while appending, or a whole file replaced by an
//! older one encrypted with the same key.
//!
//! This module is only compiled when the `encryption` feature is enabled.

use std::fmt;
use std::io::{self, Read, Write};
use std::path::Path;

use aes_gcm::aead::rand_core::RngCore;
use aes_gcm::aead::{AeadCore, AeadInPlace, KeyInit, OsRng};
use aes_gcm::{Aes256Gcm, Nonce, Tag};
use hkdf::Hkdf;
use sha2::Sha256;
use zeroize::{Zeroize, ZeroizeOnDrop, Zeroizing};

use crate::format::{self, FormatError};

pub use crate::frame::{MAX_ENCRYPTED_FRAMES, REKEY_THRESHOLD_FRAMES};

/// AES-256-GCM nonce size in bytes.
pub(crate) const NONCE_SIZE: usize = 12;

/// AES-256-GCM authentication tag size in bytes.
pub(crate) const TAG_SIZE: usize = 16;

/// Size of the random salt in each encrypted file's header.
pub(crate) const SALT_SIZE: usize = 16;

/// Maximum permitted encryption key file size in bytes.
/// Valid key files are 32 raw bytes or 64 hex bytes plus optional whitespace.
const MAX_KEY_FILE_LEN: u64 = 4096;

/// A 256-bit master key for AES-256-GCM.
///
/// The key is stored inline with no heap allocation. `Debug` redacts it, and
/// the bytes are zeroed on drop so the key doesn't linger in freed memory.
#[derive(Clone, Zeroize, ZeroizeOnDrop)]
pub struct EncryptionKey {
    bytes: [u8; 32],
}

impl fmt::Debug for EncryptionKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EncryptionKey")
            .field("bytes", &"[redacted]")
            .finish()
    }
}

impl EncryptionKey {
    /// Creates a key from raw bytes.
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self { bytes }
    }

    /// Reads an encryption key from a file.
    ///
    /// The file may contain either:
    /// - exactly 32 raw bytes, or
    /// - 64 hex characters (with optional trailing whitespace/newline)
    ///
    /// Rejects files larger than 4096 bytes and, on Unix, files readable or
    /// writable by group or others (`mode & 0o077 != 0`).
    pub fn from_file(path: &Path) -> Result<Self, FormatError> {
        let map_io = |e: io::Error| {
            FormatError::Io(io::Error::new(
                e.kind(),
                format!(
                    "failed to read encryption key file '{}': {e}",
                    path.display()
                ),
            ))
        };
        let file = std::fs::File::open(path).map_err(map_io)?;
        let metadata = file.metadata().map_err(map_io)?;

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = metadata.permissions().mode() & 0o777;
            if mode & 0o077 != 0 {
                return Err(FormatError::InvalidData(format!(
                    "encryption key file '{}' has overly permissive mode {mode:04o}; \
                     must not be accessible by group or others (use chmod 0600)",
                    path.display()
                )));
            }
        }

        if metadata.len() > MAX_KEY_FILE_LEN {
            return Err(FormatError::InvalidData(format!(
                "encryption key file '{}' is too large ({} bytes, max {MAX_KEY_FILE_LEN})",
                path.display(),
                metadata.len()
            )));
        }

        let mut data = Zeroizing::new(Vec::with_capacity(metadata.len() as usize));
        file.take(MAX_KEY_FILE_LEN + 1)
            .read_to_end(&mut data)
            .map_err(map_io)?;
        if data.len() as u64 > MAX_KEY_FILE_LEN {
            return Err(FormatError::InvalidData(format!(
                "encryption key file '{}' exceeds maximum size of {MAX_KEY_FILE_LEN} bytes",
                path.display()
            )));
        }

        // try raw 32 bytes first
        let mut key = Self { bytes: [0; 32] };
        if data.len() == 32 {
            key.bytes.copy_from_slice(&data);
            return Ok(key);
        }

        // try hex-encoded (64 chars + optional trailing whitespace)
        let trimmed = std::str::from_utf8(&data)
            .map_err(|_| {
                FormatError::InvalidData(
                    "encryption key file is not valid UTF-8 or raw 32 bytes".into(),
                )
            })?
            .trim();

        if trimmed.len() != 64 {
            return Err(FormatError::InvalidData(format!(
                "encryption key file must be 32 raw bytes or 64 hex characters, got {} bytes",
                data.len()
            )));
        }

        // work on bytes: slicing the str would panic inside a multibyte char
        let digit = |b: u8| (b as char).to_digit(16);
        for (byte, pair) in key
            .bytes
            .iter_mut()
            .zip(trimmed.as_bytes().as_chunks::<2>().0)
        {
            let (Some(hi), Some(lo)) = (digit(pair[0]), digit(pair[1])) else {
                return Err(FormatError::InvalidData(
                    "encryption key file contains invalid hex characters".into(),
                ));
            };
            *byte = (hi * 16 + lo) as u8;
        }

        Ok(key)
    }

    /// Returns the raw key bytes.
    #[cfg(test)]
    fn as_bytes(&self) -> &[u8; 32] {
        &self.bytes
    }

    /// Returns the cipher for a file with this salt. Its key is derived
    /// from the master key and the salt with HKDF-SHA256. `header` is the
    /// file's header before the salt, the file type, version and flags,
    /// so a file whose header was changed decrypts to nothing.
    pub(crate) fn file_cipher(&self, salt: &[u8; SALT_SIZE], header: &[u8]) -> FileCipher {
        let mut subkey = Zeroizing::new([0u8; 32]);
        Hkdf::<Sha256>::new(Some(salt), &self.bytes)
            .expand_multi_info(&[b"ember file key", header], subkey.as_mut())
            .expect("32 bytes is a valid HKDF-SHA256 output length");
        FileCipher::new(&subkey)
    }

    /// Picks a salt for a new file, writes it to `w` and returns the file's
    /// cipher. `header` is as for [`file_cipher`](Self::file_cipher).
    pub(crate) fn write_new_file_salt(
        &self,
        w: &mut impl Write,
        header: &[u8],
    ) -> io::Result<FileCipher> {
        let mut salt = [0u8; SALT_SIZE];
        OsRng.fill_bytes(&mut salt);
        w.write_all(&salt)?;
        Ok(self.file_cipher(&salt, header))
    }

    /// Returns `true` if `self` and `other` hold the same key material,
    /// compared in constant time via two independent AES-256-GCM authenticated
    /// probes (`aes-gcm` compares 128-bit tags with `subtle::ConstantTimeEq`).
    pub(crate) fn ct_eq(&self, other: &Self) -> bool {
        let mut salt = [0u8; SALT_SIZE];
        OsRng.fill_bytes(&mut salt);
        let domain = b"ember-rotate-key-eq-v1";
        let lhs = self.file_cipher(&salt, domain);
        let rhs = other.file_cipher(&salt, domain);

        let mut probe = Zeroizing::new(Vec::with_capacity(NONCE_SIZE + TAG_SIZE));
        for pos in 0..2u64 {
            format::clear_plain_buf(&mut probe);
            if lhs.encrypt_into(pos, b"", &mut probe).is_err() {
                return false;
            }
            if rhs.decrypt_in_place(pos, &mut probe).is_err() {
                return false;
            }
        }
        true
    }

    /// Reads a file's salt from `r`, which must be positioned at it, and
    /// returns the file's cipher. `header` is as for
    /// [`file_cipher`](Self::file_cipher).
    pub(crate) fn read_file_cipher(
        &self,
        r: &mut impl Read,
        header: &[u8],
    ) -> Result<FileCipher, FormatError> {
        let mut salt = [0u8; SALT_SIZE];
        format::read_exact(r, &mut salt)?;
        Ok(self.file_cipher(&salt, header))
    }
}

/// AES-256-GCM set up with the key for one file.
pub(crate) struct FileCipher {
    cipher: Aes256Gcm,
}

impl FileCipher {
    fn new(key: &[u8; 32]) -> Self {
        Self {
            cipher: Aes256Gcm::new(key.into()),
        }
    }

    /// Encrypts the record at `position` directly into `out` as
    /// `[nonce: 12B][ciphertext][tag: 16B]`.
    pub(crate) fn encrypt_into(
        &self,
        position: u64,
        plaintext: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), FormatError> {
        let nonce = Aes256Gcm::generate_nonce(&mut OsRng);
        let start = out.len();
        out.reserve(NONCE_SIZE + plaintext.len() + TAG_SIZE);
        out.extend_from_slice(&nonce);
        let ct_start = out.len();
        out.extend_from_slice(plaintext);
        match self.cipher.encrypt_in_place_detached(
            &nonce,
            &position.to_le_bytes(),
            &mut out[ct_start..],
        ) {
            Ok(tag) => {
                out.extend_from_slice(&tag);
                Ok(())
            }
            Err(e) => {
                out[start..].zeroize();
                out.truncate(start);
                Err(FormatError::Io(io::Error::other(format!(
                    "encryption failed: {e}"
                ))))
            }
        }
    }

    /// Decrypts a `[nonce: 12B][ciphertext][tag: 16B]` buffer produced by
    /// [`encrypt_into`](Self::encrypt_into) in place and returns the plaintext slice.
    ///
    /// Returns [`FormatError::DecryptionFailed`] if the key is wrong, the data
    /// was tampered with, or the record was moved to a different position.
    pub(crate) fn decrypt_in_place<'a>(
        &self,
        position: u64,
        body: &'a mut [u8],
    ) -> Result<&'a [u8], FormatError> {
        let Some((nonce, rest)) = body.split_first_chunk_mut::<NONCE_SIZE>() else {
            return Err(FormatError::DecryptionFailed);
        };
        let Some((ciphertext, tag)) = rest.split_last_chunk_mut::<TAG_SIZE>() else {
            return Err(FormatError::DecryptionFailed);
        };
        self.cipher
            .decrypt_in_place_detached(
                Nonce::from_slice(nonce),
                &position.to_le_bytes(),
                ciphertext,
                Tag::from_slice(tag),
            )
            .map_err(|_| FormatError::DecryptionFailed)?;
        Ok(ciphertext)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_key() -> EncryptionKey {
        EncryptionKey::from_bytes([0x42; 32])
    }

    const SALT: [u8; SALT_SIZE] = [7; SALT_SIZE];

    fn cipher(key: &EncryptionKey) -> FileCipher {
        key.file_cipher(&SALT, b"")
    }

    fn seal(fc: &FileCipher, position: u64, plaintext: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        fc.encrypt_into(position, plaintext, &mut out).unwrap();
        out
    }

    #[test]
    fn each_salt_gets_its_own_key() {
        let key = test_key();
        let mut sealed = seal(&key.file_cipher(&SALT, b""), 0, b"data");
        let other = key.file_cipher(&[8; SALT_SIZE], b"");
        assert!(matches!(
            other.decrypt_in_place(0, &mut sealed),
            Err(FormatError::DecryptionFailed)
        ));
    }

    #[test]
    fn salt_round_trips_through_a_file() {
        let key = test_key();
        let mut file = Vec::new();
        let fc = key.write_new_file_salt(&mut file, b"").unwrap();
        let mut sealed = seal(&fc, 0, b"data");
        let cipher = key.read_file_cipher(&mut file.as_slice(), b"").unwrap();
        assert_eq!(cipher.decrypt_in_place(0, &mut sealed).unwrap(), b"data");
    }

    #[test]
    fn round_trip() {
        let key = test_key();
        let plaintext = b"hello, encrypted world";

        let mut sealed = seal(&cipher(&key), 0, plaintext);
        let decrypted = cipher(&key).decrypt_in_place(0, &mut sealed).unwrap();

        assert_eq!(decrypted, plaintext);
    }

    #[test]
    fn wrong_key_fails() {
        let key = test_key();
        let wrong_key = EncryptionKey::from_bytes([0xFF; 32]);

        let mut sealed = seal(&cipher(&key), 0, b"secret data");
        let err = cipher(&wrong_key)
            .decrypt_in_place(0, &mut sealed)
            .unwrap_err();

        assert!(matches!(err, FormatError::DecryptionFailed));
    }

    #[test]
    fn tampered_ciphertext_fails() {
        let key = test_key();
        let mut sealed = seal(&cipher(&key), 0, b"integrity check");
        // flip a byte in the ciphertext (after the nonce)
        sealed[NONCE_SIZE] ^= 0xFF;

        let err = cipher(&key).decrypt_in_place(0, &mut sealed).unwrap_err();
        assert!(matches!(err, FormatError::DecryptionFailed));
    }

    #[test]
    fn a_record_moved_to_another_position_fails() {
        let key = test_key();
        let sealed = seal(&cipher(&key), 3, b"data");
        let mut copy = sealed.clone();
        assert_eq!(
            cipher(&key).decrypt_in_place(3, &mut copy).unwrap(),
            b"data"
        );
        let mut moved = sealed;
        assert!(matches!(
            cipher(&key).decrypt_in_place(4, &mut moved),
            Err(FormatError::DecryptionFailed)
        ));
    }

    #[test]
    fn empty_plaintext() {
        let key = test_key();
        let mut sealed = seal(&cipher(&key), 0, b"");
        assert_eq!(sealed.len(), NONCE_SIZE + TAG_SIZE);

        let decrypted = cipher(&key).decrypt_in_place(0, &mut sealed).unwrap();
        assert!(decrypted.is_empty());
    }

    #[test]
    fn different_nonces_per_call() {
        let key = test_key();
        let plaintext = b"same data";

        let s1 = seal(&cipher(&key), 0, plaintext);
        let s2 = seal(&cipher(&key), 0, plaintext);

        assert_ne!(&s1[..NONCE_SIZE], &s2[..NONCE_SIZE]);
        assert_ne!(&s1[NONCE_SIZE..], &s2[NONCE_SIZE..]);
    }

    fn write_key_file(path: &Path, contents: impl AsRef<[u8]>) {
        let mut f = format::open_private_file(
            path,
            std::fs::OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true),
        )
        .unwrap();
        f.write_all(contents.as_ref()).unwrap();
    }

    #[test]
    fn key_from_raw_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("key.bin");
        let raw = [0xAB; 32];
        write_key_file(&path, raw);

        let key = EncryptionKey::from_file(&path).unwrap();
        assert_eq!(*key.as_bytes(), raw);
    }

    #[test]
    fn key_from_hex_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("key.hex");
        let hex = "ab".repeat(32);
        write_key_file(&path, format!("{hex}\n"));

        let key = EncryptionKey::from_file(&path).unwrap();
        assert_eq!(*key.as_bytes(), [0xAB; 32]);
    }

    #[test]
    fn key_from_bad_file_fails() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("key.bad");
        write_key_file(&path, "too short");

        let err = EncryptionKey::from_file(&path).unwrap_err();
        assert!(matches!(err, FormatError::InvalidData(_)));
    }

    #[test]
    fn key_with_non_ascii_characters_fails() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("key.hex");
        // 64 bytes with a two-byte character at an odd offset
        write_key_file(&path, format!("a{}{}", "é", "b".repeat(61)));

        let err = EncryptionKey::from_file(&path).unwrap_err();
        assert!(matches!(err, FormatError::InvalidData(_)));
    }

    #[test]
    fn key_from_oversized_file_fails() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("key.huge");
        write_key_file(&path, vec![b'a'; (MAX_KEY_FILE_LEN as usize) + 1]);

        let err = EncryptionKey::from_file(&path).unwrap_err();
        assert!(matches!(err, FormatError::InvalidData(_)));
    }

    #[cfg(unix)]
    #[test]
    fn key_from_permissive_file_fails_and_strict_modes_succeed() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("key.bin");
        let raw = [0xCD; 32];
        write_key_file(&path, raw);

        for mode in [0o644, 0o640, 0o604, 0o660, 0o606] {
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
            let err = EncryptionKey::from_file(&path).unwrap_err();
            assert!(
                matches!(err, FormatError::InvalidData(_)),
                "mode {mode:04o} should be rejected, got {err:?}"
            );
        }

        for mode in [0o600, 0o400] {
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
            let key = EncryptionKey::from_file(&path).unwrap();
            assert_eq!(*key.as_bytes(), raw, "mode {mode:04o} should be accepted");
        }
    }

    #[test]
    fn key_from_missing_file_fails() {
        let path = std::path::Path::new("/nonexistent/key.bin");
        let err = EncryptionKey::from_file(path).unwrap_err();
        assert!(matches!(err, FormatError::Io(_)));
    }

    #[test]
    fn debug_redacts_key() {
        let key = test_key();
        let debug = format!("{key:?}");
        assert!(debug.contains("redacted"));
        assert!(!debug.contains("42"));
    }
}
