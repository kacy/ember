//! Atomic private-file writer shared by config, ACL, and cluster persistence.

use std::io::{self, Write};
use std::path::{Path, PathBuf};

/// Removes a temporary file on drop unless disarmed after a successful rename.
struct TempFileGuard {
    path: PathBuf,
    armed: bool,
}

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

/// Replaces `path` with `contents` atomically via a sibling `.tmp` file,
/// `sync_all`, rename, and Unix parent directory sync.
///
/// The temporary file is created with mode `0o600` on Unix so sensitive files
/// (such as configs containing `requirepass` or ACL files) are never briefly
/// world-readable. If `path` already exists, its permissions are preserved on
/// the replacement file.
pub(crate) fn write_file_atomic(path: &Path, contents: &[u8]) -> io::Result<()> {
    let existing_perms = match std::fs::metadata(path) {
        Ok(meta) => Some(meta.permissions()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => None,
        Err(e) => return Err(e),
    };

    let mut tmp_os = path.as_os_str().to_os_string();
    tmp_os.push(".tmp");
    let tmp_path = PathBuf::from(tmp_os);
    // A temp file left by a prior crash would keep its old permissions if reopened.
    let _ = std::fs::remove_file(&tmp_path);

    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = options.open(&tmp_path)?;
    let mut guard = TempFileGuard {
        path: tmp_path,
        armed: true,
    };

    file.write_all(contents)?;
    if let Some(perms) = existing_perms {
        file.set_permissions(perms)?;
    }
    file.sync_all()?;
    drop(file);

    std::fs::rename(&guard.path, path)?;
    guard.armed = false;

    // Fsync the parent directory so the rename survives power loss.
    #[cfg(unix)]
    if let Some(parent) = path.parent() {
        let dir = if parent.as_os_str().is_empty() {
            Path::new(".")
        } else {
            parent
        };
        if let Ok(dir_file) = std::fs::File::open(dir) {
            let _ = dir_file.sync_all();
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn creates_and_replaces_file_atomically() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.conf");

        write_file_atomic(&path, b"first").unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"first");
        assert!(!dir.path().join("state.conf.tmp").exists());

        write_file_atomic(&path, b"second").unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"second");
        assert!(!dir.path().join("state.conf.tmp").exists());
    }

    #[cfg(unix)]
    #[test]
    fn new_file_is_private_and_existing_permissions_are_preserved() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("secret.conf");

        write_file_atomic(&path, b"v1").unwrap();
        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);

        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o640)).unwrap();
        write_file_atomic(&path, b"v2").unwrap();
        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o640);
        assert_eq!(std::fs::read(&path).unwrap(), b"v2");
    }

    #[test]
    fn overwrites_stale_tmp_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("data.conf");
        let tmp = dir.path().join("data.conf.tmp");
        std::fs::write(&tmp, b"stale").unwrap();

        write_file_atomic(&path, b"fresh").unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"fresh");
        assert!(!tmp.exists());
    }
}
