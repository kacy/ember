//! Shared-secret authentication for cluster transport.
//!
//! When a [`ClusterSecret`] is configured, every gossip UDP message and
//! replication frame is authenticated with HMAC-SHA256. Unauthenticated
//! messages are silently dropped to prevent oracle attacks.

use std::fmt;
use std::io;
use std::path::Path;

use hmac::{Hmac, Mac};
use sha2::Sha256;

type HmacSha256 = Hmac<Sha256>;

/// HMAC tag length in bytes (SHA-256 output).
pub const TAG_LEN: usize = 32;

/// A shared secret used to authenticate cluster transport messages.
///
/// Pre-computes the HMAC key schedule on construction so signing and
/// verification only clone the initialized state. The [`Debug`](fmt::Debug)
/// implementation redacts the secret to prevent accidental logging.
pub struct ClusterSecret {
    template: HmacSha256,
}

impl ClusterSecret {
    /// Creates a secret from a password string.
    pub fn from_password(password: &str) -> Self {
        let template =
            HmacSha256::new_from_slice(password.as_bytes()).expect("HMAC accepts any key length");
        Self { template }
    }

    /// Creates a secret by reading and trimming trailing whitespace from a file.
    pub fn from_file(path: &Path) -> io::Result<Self> {
        let contents = std::fs::read_to_string(path)?;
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
        let mut mac = self.template.clone();
        mac.update(payload);
        mac.finalize().into_bytes().into()
    }

    /// Verifies an HMAC-SHA256 tag in constant time.
    pub fn verify(&self, payload: &[u8], tag: &[u8]) -> bool {
        let mut mac = self.template.clone();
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
}
