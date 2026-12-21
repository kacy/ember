#![cfg(feature = "encryption")]

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::process::Command;
use std::time::Duration;

use bytes::Bytes;
use ember_persistence::aof::{self, AofRecord, AofWriter};
use ember_persistence::encryption::EncryptionKey;
use ember_persistence::manifest;
use ember_persistence::recovery::{self, Recover};
use ember_persistence::snapshot::{self, SnapEntry, SnapValue, SnapshotWriter};

#[derive(Default)]
struct Recorded {
    restored: Vec<(String, SnapValue, Option<Duration>)>,
    applied: Vec<AofRecord>,
}

impl Recover for Recorded {
    fn restore(&mut self, key: String, value: SnapValue, ttl: Option<Duration>) {
        self.restored.push((key, value, ttl));
    }

    fn apply(&mut self, record: AofRecord) {
        self.applied.push(record);
    }
}

fn server_bin() -> &'static str {
    env!("CARGO_BIN_EXE_ember-server")
}

fn write_key_file(path: &Path, contents: &[u8]) {
    let mut opts = OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut f = opts.open(path).unwrap();
    f.write_all(contents).unwrap();
}

fn seed_encrypted_data_dir(data_dir: &Path, key: &EncryptionKey) -> (u64, u64) {
    manifest::check_shard_count(data_dir, 2).unwrap();

    let mut snap0 =
        SnapshotWriter::create_encrypted(snapshot::snapshot_path(data_dir, 0), 0, key).unwrap();
    snap0
        .write_entry(&SnapEntry {
            key: "alpha".into(),
            value: SnapValue::String(Bytes::from("one")),
            expires_at_ms: 0,
        })
        .unwrap();
    let snap0_id = snap0.finish().unwrap();

    let mut snap1 =
        SnapshotWriter::create_encrypted(snapshot::snapshot_path(data_dir, 1), 1, key).unwrap();
    snap1
        .write_entry(&SnapEntry {
            key: "beta".into(),
            value: SnapValue::String(Bytes::from("two")),
            expires_at_ms: 0,
        })
        .unwrap();
    let snap1_id = snap1.finish().unwrap();

    let mut aof0 =
        AofWriter::open_encrypted_for_shard(aof::aof_path(data_dir, 0), key.clone(), 0).unwrap();
    aof0.write_record(&AofRecord::Checkpoint {
        snapshot_id: snap0_id,
    })
    .unwrap();
    aof0.write_record(&AofRecord::Set {
        key: "gamma".into(),
        value: Bytes::from("three"),
        expire_ms: -1,
    })
    .unwrap();
    aof0.sync().unwrap();

    let mut aof1 =
        AofWriter::open_encrypted_for_shard(aof::aof_path(data_dir, 1), key.clone(), 1).unwrap();
    aof1.write_record(&AofRecord::Checkpoint {
        snapshot_id: snap1_id,
    })
    .unwrap();
    aof1.write_record(&AofRecord::Del { key: "beta".into() })
        .unwrap();
    aof1.sync().unwrap();

    (snap0_id, snap1_id)
}

#[test]
fn cli_rotates_encrypted_data_dir_and_recovers_only_under_new_key() {
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    fs::create_dir(&data_dir).unwrap();

    let old_key_path = tmp.path().join("old.key");
    let new_key_path = tmp.path().join("new.key");
    write_key_file(&old_key_path, &[0x31; 32]);
    // Exercise hex key file loading for the new key as well.
    write_key_file(&new_key_path, format!("{}\n", "42".repeat(32)).as_bytes());

    let old_key = EncryptionKey::from_file(&old_key_path).unwrap();
    let new_key = EncryptionKey::from_file(&new_key_path).unwrap();
    seed_encrypted_data_dir(&data_dir, &old_key);

    let output = Command::new(server_bin())
        .arg("--rotate-key")
        .arg("--data-dir")
        .arg(&data_dir)
        .arg("--encryption-key-file")
        .arg(&old_key_path)
        .arg("--new-encryption-key-file")
        .arg(&new_key_path)
        .output()
        .unwrap();

    assert!(
        output.status.success(),
        "expected exit 0, got {:?}\nstdout: {}\nstderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("rotated 2 snapshot(s) (2 entries) and 2 aof(s) (4 records)"),
        "unexpected stdout: {stdout}"
    );

    // Ensure no staged temp files remain.
    for entry in fs::read_dir(&data_dir).unwrap() {
        let name = entry.unwrap().file_name().to_string_lossy().into_owned();
        assert!(
            !name.ends_with(".rotate.tmp"),
            "leftover temp file found: {name}"
        );
    }

    // Recovery under new key restores snapshots and post-checkpoint AOF records.
    let mut rec0 = Recorded::default();
    let res0 = recovery::recover_shard_encrypted(&data_dir, 0, &new_key, &mut rec0).unwrap();
    assert!(res0.loaded_snapshot && res0.replayed_aof && !res0.stale_aof && !res0.unanchored_aof);
    assert_eq!(rec0.restored.len(), 1);
    assert_eq!(rec0.restored[0].0, "alpha");
    assert_eq!(
        rec0.applied,
        vec![AofRecord::Set {
            key: "gamma".into(),
            value: Bytes::from("three"),
            expire_ms: -1,
        }]
    );

    let mut rec1 = Recorded::default();
    let res1 = recovery::recover_shard_encrypted(&data_dir, 1, &new_key, &mut rec1).unwrap();
    assert!(res1.loaded_snapshot && res1.replayed_aof && !res1.stale_aof && !res1.unanchored_aof);
    assert_eq!(rec1.restored.len(), 1);
    assert_eq!(rec1.restored[0].0, "beta");
    assert_eq!(rec1.applied, vec![AofRecord::Del { key: "beta".into() }]);

    // Recovery under old key must fail on both shards.
    let mut fail = Recorded::default();
    assert!(recovery::recover_shard_encrypted(&data_dir, 0, &old_key, &mut fail).is_err());
    assert!(recovery::recover_shard_encrypted(&data_dir, 1, &old_key, &mut fail).is_err());
}

#[test]
fn cli_refuses_rotation_while_data_dir_lock_is_held() {
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    fs::create_dir(&data_dir).unwrap();

    let old_key_path = tmp.path().join("old.key");
    let new_key_path = tmp.path().join("new.key");
    write_key_file(&old_key_path, &[0x55; 32]);
    write_key_file(&new_key_path, &[0x66; 32]);

    let old_key = EncryptionKey::from_file(&old_key_path).unwrap();
    seed_encrypted_data_dir(&data_dir, &old_key);

    let snap0_path = snapshot::snapshot_path(&data_dir, 0);
    let snap0_before = fs::read(&snap0_path).unwrap();

    // Hold the exclusive data-dir lock just as a running ember-server does.
    let lock_file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(data_dir.join(".lock"))
        .unwrap();
    lock_file.try_lock().unwrap();

    let output = Command::new(server_bin())
        .arg("--rotate-key")
        .arg("--data-dir")
        .arg(&data_dir)
        .arg("--encryption-key-file")
        .arg(&old_key_path)
        .arg("--new-encryption-key-file")
        .arg(&new_key_path)
        .output()
        .unwrap();

    assert!(
        !output.status.success(),
        "expected refusal while lock is held"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("already locked"),
        "expected lock error, got stderr: {stderr}"
    );
    assert_eq!(fs::read(&snap0_path).unwrap(), snap0_before);

    // Releasing the lock allows rotation to proceed cleanly.
    drop(lock_file);
    let output = Command::new(server_bin())
        .arg("--rotate-key")
        .arg("--data-dir")
        .arg(&data_dir)
        .arg("--encryption-key-file")
        .arg(&old_key_path)
        .arg("--new-encryption-key-file")
        .arg(&new_key_path)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "expected success after lock release, stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn cli_validates_required_rotate_key_flags_and_errors() {
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    fs::create_dir(&data_dir).unwrap();
    let old_key_path = tmp.path().join("old.key");
    let new_key_path = tmp.path().join("new.key");
    write_key_file(&old_key_path, &[0x77; 32]);
    write_key_file(&new_key_path, &[0x88; 32]);

    // Missing --data-dir
    let out = Command::new(server_bin())
        .args(["--rotate-key", "--encryption-key-file"])
        .arg(&old_key_path)
        .arg("--new-encryption-key-file")
        .arg(&new_key_path)
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("--data-dir"));

    // Missing --encryption-key-file
    let out = Command::new(server_bin())
        .args(["--rotate-key", "--data-dir"])
        .arg(&data_dir)
        .arg("--new-encryption-key-file")
        .arg(&new_key_path)
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("--encryption-key-file"));

    // Missing --new-encryption-key-file
    let out = Command::new(server_bin())
        .args(["--rotate-key", "--data-dir"])
        .arg(&data_dir)
        .arg("--encryption-key-file")
        .arg(&old_key_path)
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("--new-encryption-key-file"));

    // --new-encryption-key-file without --rotate-key
    let out = Command::new(server_bin())
        .arg("--new-encryption-key-file")
        .arg(&new_key_path)
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("--rotate-key"));

    // Nonexistent --data-dir must fail without creating it.
    let missing_dir = tmp.path().join("does-not-exist");
    let out = Command::new(server_bin())
        .arg("--rotate-key")
        .arg("--data-dir")
        .arg(&missing_dir)
        .arg("--encryption-key-file")
        .arg(&old_key_path)
        .arg("--new-encryption-key-file")
        .arg(&new_key_path)
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(!missing_dir.exists());

    // Identical keys rejected.
    let out = Command::new(server_bin())
        .arg("--rotate-key")
        .arg("--data-dir")
        .arg(&data_dir)
        .arg("--encryption-key-file")
        .arg(&old_key_path)
        .arg("--new-encryption-key-file")
        .arg(&old_key_path)
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("identical"));

    // Overly permissive key file permissions rejected on Unix.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let bad_perms_key = tmp.path().join("world_readable.key");
        write_key_file(&bad_perms_key, &[0x99; 32]);
        fs::set_permissions(&bad_perms_key, fs::Permissions::from_mode(0o644)).unwrap();

        let out = Command::new(server_bin())
            .arg("--rotate-key")
            .arg("--data-dir")
            .arg(&data_dir)
            .arg("--encryption-key-file")
            .arg(&old_key_path)
            .arg("--new-encryption-key-file")
            .arg(&bad_perms_key)
            .output()
            .unwrap();
        assert!(!out.status.success());
        assert!(String::from_utf8_lossy(&out.stderr).contains("permissive"));
    }
}

#[test]
fn cli_wrong_old_key_exits_nonzero_leaving_files_untouched() {
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    fs::create_dir(&data_dir).unwrap();

    let real_old_path = tmp.path().join("real_old.key");
    let wrong_old_path = tmp.path().join("wrong_old.key");
    let new_key_path = tmp.path().join("new.key");
    write_key_file(&real_old_path, &[0xAA; 32]);
    write_key_file(&wrong_old_path, &[0xBB; 32]);
    write_key_file(&new_key_path, &[0xCC; 32]);

    let real_old = EncryptionKey::from_file(&real_old_path).unwrap();
    seed_encrypted_data_dir(&data_dir, &real_old);

    let snap0_path = snapshot::snapshot_path(&data_dir, 0);
    let aof0_path = aof::aof_path(&data_dir, 0);
    let snap0_before = fs::read(&snap0_path).unwrap();
    let aof0_before = fs::read(&aof0_path).unwrap();

    let out = Command::new(server_bin())
        .arg("--rotate-key")
        .arg("--data-dir")
        .arg(&data_dir)
        .arg("--encryption-key-file")
        .arg(&wrong_old_path)
        .arg("--new-encryption-key-file")
        .arg(&new_key_path)
        .output()
        .unwrap();

    assert!(!out.status.success());
    assert_eq!(fs::read(&snap0_path).unwrap(), snap0_before);
    assert_eq!(fs::read(&aof0_path).unwrap(), aof0_before);

    for entry in fs::read_dir(&data_dir).unwrap() {
        let name = entry.unwrap().file_name().to_string_lossy().into_owned();
        assert!(!name.ends_with(".rotate.tmp"), "leftover tmp: {name}");
    }
}
