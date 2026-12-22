//! Records how many shards wrote a data directory.
//!
//! Keys are routed to shards by hash modulo the shard count, and each shard
//! keeps its own AOF and snapshot. Starting with a different count would
//! leave some shard files unread and route recovered keys to shards that do
//! not hold them, so the count is saved next to the data and checked at
//! startup.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use crate::format;

pub(crate) const MANIFEST_FILE: &str = "shards";

/// Errors returned when checking or persisting the shard-count manifest.
#[derive(Debug, thiserror::Error)]
pub enum ManifestError {
    /// The data directory already contains data written with a different shard count.
    #[error(
        "{path} holds data for {expected} shards, but the server is configured for \
         {configured}. set shards = {expected} to use this data",
        path = path.display()
    )]
    ShardCountMismatch {
        path: PathBuf,
        expected: usize,
        configured: usize,
    },

    /// The manifest file exists but does not contain a valid shard count.
    #[error("{} does not hold a shard count", path.display())]
    InvalidManifest { path: PathBuf },

    /// An I/O error occurred while reading or writing the data directory.
    #[error("cannot check shard count in {}: {source}", path.display())]
    Io {
        path: PathBuf,
        #[source]
        source: io::Error,
    },

    /// An offline key rotation was interrupted mid-swap and must be resumed
    /// before starting the server.
    #[error(
        "interrupted key rotation detected (found {}); re-run `ember-server --rotate-key` to complete the rotation before starting the server",
        path.display()
    )]
    InterruptedKeyRotation { path: PathBuf },
}

/// Checks that `data_dir` was written with `shard_count` shards, then
/// records that count.
///
/// Uses the saved count when there is one. A directory from before the
/// count was saved falls back to the highest shard number among its files.
/// Returns a [`ManifestError`] when the counts differ or I/O fails.
pub fn check_shard_count(data_dir: &Path, shard_count: usize) -> Result<(), ManifestError> {
    let io_error = |source: io::Error| ManifestError::Io {
        path: data_dir.to_path_buf(),
        source,
    };
    fs::create_dir_all(data_dir).map_err(io_error)?;

    if let Some(path) = format::pending_rotation_journal(data_dir).map_err(io_error)? {
        return Err(ManifestError::InterruptedKeyRotation { path });
    }

    let manifest = data_dir.join(MANIFEST_FILE);
    let (previous, has_manifest) = match fs::read_to_string(&manifest) {
        Ok(contents) => {
            let count =
                contents
                    .trim()
                    .parse::<usize>()
                    .map_err(|_| ManifestError::InvalidManifest {
                        path: manifest.clone(),
                    })?;
            (Some(count), true)
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => (shard_count_from_files(data_dir)?, false),
        Err(e) => return Err(io_error(e)),
    };

    if let Some(previous) = previous {
        if previous != shard_count {
            return Err(ManifestError::ShardCountMismatch {
                path: data_dir.to_path_buf(),
                expected: previous,
                configured: shard_count,
            });
        }
        // A manifest that already holds the matching count is left alone.
        if has_manifest {
            return Ok(());
        }
    }

    // Synced before and after the rename so a power loss cannot leave an
    // empty manifest that would prevent the next startup.
    let tmp = data_dir.join(format!("{MANIFEST_FILE}.tmp"));
    format::write_atomic_private(&manifest, &tmp, format!("{shard_count}\n").as_bytes())
        .map_err(io_error)?;
    Ok(())
}

/// Infers the shard count from `shard-<id>.aof` and `shard-<id>.snap` files.
/// Returns `None` for a directory with no shard files.
fn shard_count_from_files(data_dir: &Path) -> Result<Option<usize>, ManifestError> {
    let io_error = |source: io::Error| ManifestError::Io {
        path: data_dir.to_path_buf(),
        source,
    };
    let mut highest: Option<usize> = None;
    for entry in fs::read_dir(data_dir).map_err(io_error)? {
        let entry = entry.map_err(io_error)?;
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        let Some(rest) = name.strip_prefix("shard-") else {
            continue;
        };
        let Some(id_str) = rest
            .strip_suffix(".aof")
            .or_else(|| rest.strip_suffix(".snap"))
        else {
            continue;
        };
        if let Ok(id) = id_str.parse::<usize>() {
            highest = Some(highest.map_or(id, |cur| cur.max(id)));
        }
    }
    Ok(highest.and_then(|id| id.checked_add(1)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn records_the_count_and_rejects_a_different_one() {
        let dir = tempfile::tempdir().unwrap();
        check_shard_count(dir.path(), 4).unwrap();
        check_shard_count(dir.path(), 4).unwrap();

        let err = check_shard_count(dir.path(), 2).unwrap_err();
        assert!(matches!(
            err,
            ManifestError::ShardCountMismatch {
                expected: 4,
                configured: 2,
                ..
            }
        ));
        assert!(err.to_string().contains("4 shards"), "{err}");
    }

    #[test]
    fn infers_the_count_from_older_data() {
        let dir = tempfile::tempdir().unwrap();
        for file in ["shard-0.aof", "shard-1.snap", "shard-2.aof", "other.txt"] {
            fs::write(dir.path().join(file), b"").unwrap();
        }
        let err = check_shard_count(dir.path(), 8).unwrap_err();
        assert!(matches!(
            err,
            ManifestError::ShardCountMismatch {
                expected: 3,
                configured: 8,
                ..
            }
        ));
        assert!(err.to_string().contains("3 shards"), "{err}");

        check_shard_count(dir.path(), 3).unwrap();
        assert_eq!(
            fs::read_to_string(dir.path().join(MANIFEST_FILE)).unwrap(),
            "3\n"
        );
    }

    #[test]
    fn rejects_invalid_manifest_contents() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join(MANIFEST_FILE), "not-a-number\n").unwrap();
        let err = check_shard_count(dir.path(), 4).unwrap_err();
        assert!(matches!(err, ManifestError::InvalidManifest { .. }));
    }

    #[test]
    fn rejects_startup_when_rotation_commit_journal_exists() {
        let dir = tempfile::tempdir().unwrap();
        check_shard_count(dir.path(), 2).unwrap();
        let journal = dir.path().join(format::ROTATE_JOURNAL_FILE);
        fs::write(&journal, b"EMBER-ROTATE-JOURNAL-V1\n").unwrap();

        let err = check_shard_count(dir.path(), 2).unwrap_err();
        assert!(
            matches!(err, ManifestError::InterruptedKeyRotation { ref path } if path == &journal),
            "expected InterruptedKeyRotation, got {err:?}"
        );
        assert!(err.to_string().contains("--rotate-key"), "{err}");
    }
}
