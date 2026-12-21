#![no_main]

use std::fs;
use std::path::PathBuf;

use ember_persistence::encryption::EncryptionKey;
use ember_persistence::snapshot::{
    deserialize_snap_value, read_snapshot_from_bytes, serialize_snap_value, write_snapshot_bytes,
    SnapshotReader,
};
use libfuzzer_sys::fuzz_target;

thread_local! {
    static SCRATCH_DIR: tempfile::TempDir = tempfile::tempdir().expect("create fuzz temp dir");
}

fn write_scratch(name: &str, data: &[u8]) -> Option<PathBuf> {
    SCRATCH_DIR.with(|dir| {
        let path = dir.path().join(name);
        fs::write(&path, data).ok()?;
        Some(path)
    })
}

fn drain_snapshot_reader(mut reader: SnapshotReader) {
    while let Ok(Some(_entry)) = reader.read_entry() {}
    let _ = reader.verify_footer();
}

fuzz_target!(|data: &[u8]| {
    // 1. Standalone serialized SnapValue (used by DUMP/RESTORE/MIGRATE).
    if let Ok(value) = deserialize_snap_value(data) {
        let encoded = serialize_snap_value(&value).expect("decoded SnapValue must re-encode");
        let reparsed =
            deserialize_snap_value(&encoded).expect("re-encoded SnapValue must decode cleanly");
        assert_eq!(reparsed, value);
    }

    // 2. In-memory replication snapshot byte stream.
    if let Ok((shard_id, entries)) = read_snapshot_from_bytes(data) {
        let encoded =
            write_snapshot_bytes(shard_id, &entries).expect("decoded snapshot must re-encode");
        let (re_shard, re_entries) =
            read_snapshot_from_bytes(&encoded).expect("re-encoded snapshot must decode cleanly");
        assert_eq!(re_shard, shard_id);
        assert_eq!(re_entries, entries);
    }

    // 3. Framed snapshot file decoding (plaintext and encrypted).
    let Some(path) = write_scratch("fuzz.snap", data) else {
        return;
    };

    if let Ok(reader) = SnapshotReader::open(&path) {
        drain_snapshot_reader(reader);
    }

    let key = EncryptionKey::from_bytes([0x42; 32]);
    if let Ok(reader) = SnapshotReader::open_encrypted(&path, &key) {
        drain_snapshot_reader(reader);
    }
});
