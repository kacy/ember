#![no_main]

use std::fs;
use std::path::PathBuf;

use ember_persistence::aof::{AofReader, AofRecord};
use ember_persistence::encryption::EncryptionKey;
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

fn drain_aof_reader(mut reader: AofReader, total_len: u64) {
    while let Ok(Some(_record)) = reader.read_record() {
        assert!(reader.valid_len() <= total_len);
    }
    assert!(reader.valid_len() <= total_len);
}

fuzz_target!(|data: &[u8]| {
    // 1. Direct binary record decoding + round-trip verification.
    if let Ok(record) = AofRecord::from_bytes(data) {
        let encoded = record.to_bytes().expect("decoded record must re-encode");
        let reparsed =
            AofRecord::from_bytes(&encoded).expect("re-encoded record must decode cleanly");
        assert_eq!(reparsed, record);
    }

    // 2. Framed AOF file decoding (plaintext, legacy v6 encrypted, shard-bound v7 encrypted).
    let Some(path) = write_scratch("fuzz.aof", data) else {
        return;
    };
    let total_len = data.len() as u64;

    if let Ok(reader) = AofReader::open(&path) {
        drain_aof_reader(reader, total_len);
    }

    let key = EncryptionKey::from_bytes([0x42; 32]);
    if let Ok(reader) = AofReader::open_encrypted(&path, &key) {
        drain_aof_reader(reader, total_len);
    }
    if let Ok(reader) = AofReader::open_encrypted_for_shard(&path, &key, 0) {
        drain_aof_reader(reader, total_len);
    }
});
