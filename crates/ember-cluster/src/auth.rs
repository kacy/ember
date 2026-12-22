//! Shared-secret authentication for cluster transport.
//!
//! When a [`ClusterSecret`] is configured, every gossip UDP message and
//! replication frame is authenticated with HMAC-SHA256. Unauthenticated
//! messages are silently dropped to prevent oracle attacks.

use std::fmt;
use std::io::{self, Read};
use std::path::Path;

use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};
use zeroize::{Zeroize, ZeroizeOnDrop, Zeroizing};

type HmacSha256 = Hmac<Sha256>;

/// HMAC tag length in bytes (SHA-256 output).
pub const TAG_LEN: usize = 32;

/// SHA-256 block size in bytes used for RFC 2104 normalized HMAC keys.
const HMAC_BLOCK_LEN: usize = 64;

/// Maximum permitted cluster auth password file size in bytes.
const MAX_PASSWORD_FILE_LEN: u64 = 4096;

/// A shared secret used to authenticate cluster transport messages.
///
/// Stores the RFC 2104 block-sized HMAC-SHA256 key inline so the key bytes are
/// automatically scrubbed on drop via [`ZeroizeOnDrop`]. The [`Debug`](fmt::Debug)
/// implementation redacts the secret to prevent accidental logging.
#[derive(Zeroize, ZeroizeOnDrop)]
pub struct ClusterSecret {
    key: [u8; HMAC_BLOCK_LEN],
}

impl ClusterSecret {
    /// Creates a secret from a password string.
    pub fn from_password(password: &str) -> Self {
        let bytes = password.as_bytes();
        let mut key = [0u8; HMAC_BLOCK_LEN];
        if bytes.len() <= HMAC_BLOCK_LEN {
            key[..bytes.len()].copy_from_slice(bytes);
        } else {
            let digest = Sha256::digest(bytes);
            key[..digest.len()].copy_from_slice(&digest);
        }
        Self { key }
    }

    /// Creates a secret by reading and trimming trailing whitespace from a file.
    ///
    /// Rejects files larger than 4096 bytes, empty/whitespace-only files, and
    /// on Unix files accessible by group or others (`mode & 0o077 != 0`).
    pub fn from_file(path: &Path) -> io::Result<Self> {
        let file = std::fs::File::open(path)?;
        let metadata = file.metadata()?;

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = metadata.permissions().mode() & 0o777;
            if mode & 0o077 != 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "cluster auth password file '{}' has overly permissive mode {mode:04o}; \
                         must not be accessible by group or others (use chmod 0600)",
                        path.display()
                    ),
                ));
            }
        }

        if metadata.len() > MAX_PASSWORD_FILE_LEN {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "cluster auth password file '{}' is too large ({} bytes, max {MAX_PASSWORD_FILE_LEN})",
                    path.display(),
                    metadata.len()
                ),
            ));
        }

        let mut data = Zeroizing::new(Vec::with_capacity(metadata.len() as usize));
        file.take(MAX_PASSWORD_FILE_LEN + 1)
            .read_to_end(&mut data)?;
        if data.len() as u64 > MAX_PASSWORD_FILE_LEN {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "cluster auth password file '{}' exceeds maximum size of {MAX_PASSWORD_FILE_LEN} bytes",
                    path.display()
                ),
            ));
        }

        let contents = std::str::from_utf8(&data).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "cluster auth password file is not valid UTF-8",
            )
        })?;
        let password = contents.trim_end();
        if password.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "cluster auth password file is empty",
            ));
        }
        Ok(Self::from_password(password))
    }

    /// Computes an HMAC-SHA256 tag over `payload`.
    pub fn sign(&self, payload: &[u8]) -> [u8; TAG_LEN] {
        let mut mac =
            HmacSha256::new_from_slice(&self.key).expect("HMAC accepts fixed-size block key");
        mac.update(payload);
        mac.finalize().into_bytes().into()
    }

    /// Verifies an HMAC-SHA256 tag in constant time.
    pub fn verify(&self, payload: &[u8], tag: &[u8]) -> bool {
        let mut mac =
            HmacSha256::new_from_slice(&self.key).expect("HMAC accepts fixed-size block key");
        mac.update(payload);
        mac.verify_slice(tag).is_ok()
    }
}

impl fmt::Debug for ClusterSecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClusterSecret")
            .field("key", &"[redacted]")
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn sign_and_verify_roundtrip() {
        let secret = ClusterSecret::from_password("test-secret");
        let payload = b"hello cluster";
        let tag = secret.sign(payload);
        assert!(secret.verify(payload, &tag));
    }

    #[test]
    fn normalized_key_matches_raw_hmac_for_short_block_and_long_passwords() {
        let payload = b"rfc2104-check";
        for len in [1usize, 16, 63, 64, 65, 128, 256] {
            let password: String = (0..len).map(|i| (b'a' + (i % 26) as u8) as char).collect();
            let secret = ClusterSecret::from_password(&password);
            let mut raw = HmacSha256::new_from_slice(password.as_bytes()).unwrap();
            raw.update(payload);
            let expected: [u8; TAG_LEN] = raw.finalize().into_bytes().into();
            assert_eq!(secret.sign(payload), expected, "mismatch for len={len}");
            assert!(secret.verify(payload, &expected));
        }
    }

    #[test]
    fn cluster_secret_implements_zeroize_on_drop() {
        fn assert_zeroize_on_drop<T: ZeroizeOnDrop>() {}
        assert_zeroize_on_drop::<ClusterSecret>();
    }

    #[test]
    fn wrong_secret_rejects() {
        let s1 = ClusterSecret::from_password("secret-a");
        let s2 = ClusterSecret::from_password("secret-b");
        let tag = s1.sign(b"data");
        assert!(!s2.verify(b"data", &tag));
    }

    #[test]
    fn tampered_payload_rejects() {
        let secret = ClusterSecret::from_password("test");
        let tag = secret.sign(b"original");
        assert!(!secret.verify(b"tampered", &tag));
    }

    #[test]
    fn wrong_tag_length_rejects() {
        let secret = ClusterSecret::from_password("test");
        assert!(!secret.verify(b"data", &[0u8; 16]));
    }

    #[test]
    fn debug_redacts_secret() {
        let secret = ClusterSecret::from_password("super-secret");
        let debug = format!("{secret:?}");
        assert!(!debug.contains("super-secret"));
        assert!(debug.contains("redacted"));
    }

    #[test]
    fn from_file_trims_trailing_whitespace_and_rejects_empty() {
        let mut valid = tempfile::NamedTempFile::new().unwrap();
        writeln!(valid, "file-secret").unwrap();
        let from_file = ClusterSecret::from_file(valid.path()).unwrap();
        let from_pass = ClusterSecret::from_password("file-secret");
        let tag = from_pass.sign(b"payload");
        assert!(from_file.verify(b"payload", &tag));

        let mut empty = tempfile::NamedTempFile::new().unwrap();
        writeln!(empty, "   ").unwrap();
        let err = ClusterSecret::from_file(empty.path()).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn from_file_rejects_oversized_file() {
        let mut oversized = tempfile::NamedTempFile::new().unwrap();
        let big = vec![b'x'; (MAX_PASSWORD_FILE_LEN as usize) + 1];
        oversized.write_all(&big).unwrap();
        let err = ClusterSecret::from_file(oversized.path()).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(err.to_string().contains("too large"), "{err}");
    }

    #[cfg(unix)]
    #[test]
    fn from_file_enforces_owner_only_permissions() {
        use std::os::unix::fs::PermissionsExt;

        let mut file = tempfile::NamedTempFile::new().unwrap();
        writeln!(file, "secret-value").unwrap();

        for bad_mode in [0o644, 0o640, 0o604, 0o660] {
            std::fs::set_permissions(file.path(), std::fs::Permissions::from_mode(bad_mode))
                .unwrap();
            let err = ClusterSecret::from_file(file.path()).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidData);
            assert!(err.to_string().contains("0600"), "{err}");
        }

        for good_mode in [0o600, 0o400] {
            std::fs::set_permissions(file.path(), std::fs::Permissions::from_mode(good_mode))
                .unwrap();
            assert!(
                ClusterSecret::from_file(file.path()).is_ok(),
                "mode {good_mode:04o} should be accepted"
            );
        }
    }
}
