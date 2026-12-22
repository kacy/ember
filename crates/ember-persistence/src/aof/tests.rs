use bytes::Bytes;

use super::record::{TAG_CHECKPOINT_LEGACY, TAG_PFSETREGISTERS, TAG_SET, TAG_SETBIT, TAG_SETRANGE};
use super::*;

type Result = std::result::Result<(), Box<dyn std::error::Error>>;

fn temp_dir() -> tempfile::TempDir {
    tempfile::tempdir().expect("create temp dir")
}

/// One record of every kind the writer can produce (plus edge cases like
/// `Set` with no expiry and multi-element collections).
fn one_of_each_record() -> Vec<AofRecord> {
    let key = || String::from("k");
    let val = || Bytes::from("v");
    vec![
        AofRecord::Set {
            key: key(),
            value: val(),
            expire_ms: 1_000,
        },
        AofRecord::Set {
            key: "no_ttl".into(),
            value: val(),
            expire_ms: -1,
        },
        AofRecord::Del { key: key() },
        AofRecord::Expire {
            key: key(),
            seconds: 60,
        },
        AofRecord::LPush {
            key: key(),
            values: vec![val(), Bytes::from("v2")],
        },
        AofRecord::RPush {
            key: key(),
            values: vec![val(), Bytes::from("v2")],
        },
        AofRecord::LPop { key: key() },
        AofRecord::RPop { key: key() },
        AofRecord::LSet {
            key: key(),
            index: -1,
            value: val(),
        },
        AofRecord::LTrim {
            key: key(),
            start: 0,
            stop: -2,
        },
        AofRecord::LInsert {
            key: key(),
            before: true,
            pivot: val(),
            value: val(),
        },
        AofRecord::LRem {
            key: key(),
            count: -2,
            value: val(),
        },
        AofRecord::ZAdd {
            key: key(),
            members: vec![(1.5, "m".into()), (200.5, "m2".into())],
        },
        AofRecord::ZRem {
            key: key(),
            members: vec!["m".into(), "m2".into()],
        },
        AofRecord::Persist { key: key() },
        AofRecord::Pexpire {
            key: key(),
            milliseconds: 500,
        },
        AofRecord::Pexpireat {
            key: key(),
            timestamp_ms: 1_700_000_000_000,
        },
        AofRecord::Incr { key: key() },
        AofRecord::Decr { key: key() },
        AofRecord::HSet {
            key: key(),
            fields: vec![("f1".into(), val()), ("f2".into(), Bytes::from("v2"))],
        },
        AofRecord::HDel {
            key: key(),
            fields: vec!["f1".into(), "f2".into()],
        },
        AofRecord::HIncrBy {
            key: key(),
            field: "f".into(),
            delta: -42,
        },
        AofRecord::SAdd {
            key: key(),
            members: vec!["m1".into(), "m2".into()],
        },
        AofRecord::SRem {
            key: key(),
            members: vec!["m1".into()],
        },
        AofRecord::IncrBy {
            key: key(),
            delta: 7,
        },
        AofRecord::DecrBy {
            key: key(),
            delta: 7,
        },
        AofRecord::Append {
            key: key(),
            value: val(),
        },
        AofRecord::SetRange {
            key: key(),
            offset: 3,
            value: val(),
        },
        AofRecord::SetBit {
            key: key(),
            offset: 9,
            value: 1,
        },
        AofRecord::BitOp {
            op: 1,
            dest: "d".into(),
            keys: vec![key(), key()],
        },
        AofRecord::Rename {
            key: key(),
            newkey: "n".into(),
        },
        AofRecord::Copy {
            source: key(),
            destination: "d".into(),
            replace: true,
        },
        AofRecord::SetExpireAt {
            key: key(),
            value: val(),
            timestamp_ms: 1_700_000_000_000,
        },
        AofRecord::FlushAll,
        AofRecord::Checkpoint {
            snapshot_id: 0xDEAD_BEEF_CAFE_BABE,
        },
        AofRecord::Restore {
            key: key(),
            ttl_ms: 5_000,
            data: val(),
        },
        #[cfg(feature = "vector")]
        AofRecord::VAdd {
            key: key(),
            element: "e".into(),
            vector: vec![0.5, -1.0],
            metric: 0,
            quantization: 0,
            connectivity: 16,
            expansion_add: 64,
        },
        #[cfg(feature = "vector")]
        AofRecord::VRem {
            key: key(),
            element: "e".into(),
        },
        #[cfg(feature = "protobuf")]
        AofRecord::ProtoSet {
            key: key(),
            type_name: "t.T".into(),
            data: val(),
            expire_ms: -1,
        },
        #[cfg(feature = "protobuf")]
        AofRecord::ProtoRegister {
            name: "t".into(),
            descriptor: val(),
        },
        AofRecord::PfAdd {
            key: key(),
            elements: vec![Bytes::from_static(b"e1"), Bytes::from_static(b"\x00\xff")],
        },
        AofRecord::PfAdd {
            key: "empty_hll".into(),
            elements: vec![],
        },
        AofRecord::PfSetRegisters {
            key: key(),
            registers: Bytes::from(vec![0x33u8; crate::HLL_DENSE_SIZE]),
        },
    ]
}

#[test]
fn record_bytes_round_trip_covers_every_record_kind() -> Result {
    let mut reused = Vec::new();
    for record in one_of_each_record() {
        let bytes = record.to_bytes()?;
        assert_eq!(AofRecord::from_bytes(&bytes)?, record);

        reused.clear();
        record.encode_into(&mut reused)?;
        assert_eq!(reused, bytes);
    }
    Ok(())
}

#[test]
fn writer_reader_round_trip_covers_every_record_kind() -> Result {
    let dir = temp_dir();
    let path = dir.path().join("all.aof");
    let records = one_of_each_record();
    {
        let mut writer = AofWriter::open(&path)?;
        for record in &records {
            writer.write_record(record)?;
        }
        writer.sync()?;
    }

    let mut reader = AofReader::open(&path)?;
    let mut got = Vec::new();
    while let Some(record) = reader.read_record()? {
        got.push(record);
    }
    assert_eq!(got, records);
    assert_eq!(reader.valid_len(), fs::metadata(&path)?.len());
    Ok(())
}

#[test]
fn empty_aof_returns_no_records() -> Result {
    let dir = temp_dir();
    let path = dir.path().join("empty.aof");

    {
        let _writer = AofWriter::open(&path)?;
    }

    let mut reader = AofReader::open(&path)?;
    assert_eq!(reader.valid_len(), frame::HEADER_LEN as u64);
    assert!(reader.read_record()?.is_none());
    assert_eq!(reader.valid_len(), frame::HEADER_LEN as u64);
    Ok(())
}

#[test]
fn valid_len_tracks_each_record_and_stops_before_torn_tail() -> Result {
    let dir = temp_dir();
    let path = dir.path().join("offsets.aof");

    let mut ends = Vec::new();
    {
        let mut writer = AofWriter::open(&path)?;
        for key in ["first", "second", "third"] {
            writer.write_record(&AofRecord::Set {
                key: key.into(),
                value: Bytes::from("payload"),
                expire_ms: -1,
            })?;
            writer.flush()?;
            ends.push(fs::metadata(&path)?.len());
        }
    }

    // append a torn tail after the third record
    {
        let mut file = OpenOptions::new().append(true).open(&path)?;
        file.write_all(&[TAG_SET, 0, 1])?;
    }

    let mut reader = AofReader::open(&path)?;
    assert_eq!(reader.valid_len(), frame::HEADER_LEN as u64);
    for expected_end in &ends {
        assert!(reader.read_record()?.is_some());
        assert_eq!(reader.valid_len(), *expected_end);
    }
    assert!(reader.read_record()?.is_none());
    assert_eq!(reader.valid_len(), *ends.last().unwrap());
    Ok(())
}

#[test]
fn corrupt_crc_detected() -> Result {
    let dir = temp_dir();
    let path = dir.path().join("corrupt.aof");

    {
        let mut writer = AofWriter::open(&path)?;
        writer.write_record(&AofRecord::Set {
            key: "k".into(),
            value: Bytes::from("v"),
            expire_ms: -1,
        })?;
        writer.flush()?;
    }

    // corrupt the last byte (part of the CRC)
    let mut data = fs::read(&path)?;
    let last = data.len() - 1;
    data[last] ^= 0xFF;
    fs::write(&path, &data)?;

    let mut reader = AofReader::open(&path)?;
    let err = reader.read_record().unwrap_err();
    assert!(matches!(err, FormatError::ChecksumMismatch { .. }));
    Ok(())
}

#[test]
fn missing_magic_is_error() {
    let dir = temp_dir();
    let path = dir.path().join("bad.aof");
    fs::write(&path, b"NOT_AOF_DATA").unwrap();

    let err = AofReader::open(&path).unwrap_err();
    assert!(matches!(err, FormatError::InvalidMagic));
}

#[test]
fn truncate_resets_aof() -> Result {
    let dir = temp_dir();
    let path = dir.path().join("reset.aof");

    {
        let mut writer = AofWriter::open(&path)?;
        writer.write_record(&AofRecord::Set {
            key: "old".into(),
            value: Bytes::from("data"),
            expire_ms: -1,
        })?;
        writer.truncate(7)?;

        writer.write_record(&AofRecord::Set {
            key: "new".into(),
            value: Bytes::from("fresh"),
            expire_ms: -1,
        })?;
        writer.sync()?;
    }

    let mut reader = AofReader::open(&path)?;
    assert_eq!(
        reader.read_record()?,
        Some(AofRecord::Checkpoint { snapshot_id: 7 })
    );
    let rec = reader.read_record()?.unwrap();
    match rec {
        AofRecord::Set { key, .. } => assert_eq!(key, "new"),
        other => panic!("expected Set, got {other:?}"),
    }
    assert!(reader.read_record()?.is_none());
    Ok(())
}

#[test]
fn aof_path_format() {
    let p = aof_path(Path::new("/data"), 3);
    assert_eq!(p, PathBuf::from("/data/shard-3.aof"));
}

#[test]
fn rejects_negative_setrange_offset() {
    let mut buf = Vec::new();
    format::write_u8(&mut buf, TAG_SETRANGE).unwrap();
    format::write_bytes(&mut buf, b"k").unwrap();
    format::write_i64(&mut buf, -5).unwrap();
    format::write_bytes(&mut buf, b"val").unwrap();

    let err = AofRecord::from_bytes(&buf).unwrap_err();
    assert!(matches!(err, FormatError::InvalidData(_)));
}

#[test]
fn rejects_negative_setbit_offset_and_invalid_bit_value() {
    let mut neg = Vec::new();
    format::write_u8(&mut neg, TAG_SETBIT).unwrap();
    format::write_bytes(&mut neg, b"k").unwrap();
    format::write_i64(&mut neg, -1).unwrap();
    format::write_u8(&mut neg, 1).unwrap();
    assert!(matches!(
        AofRecord::from_bytes(&neg),
        Err(FormatError::InvalidData(_))
    ));

    let bad_val = AofRecord::SetBit {
        key: "k".into(),
        offset: 4,
        value: 2,
    }
    .to_bytes()
    .unwrap();
    assert!(matches!(
        AofRecord::from_bytes(&bad_val),
        Err(FormatError::InvalidData(_))
    ));
}

#[test]
fn rejects_nan_zadd_score() {
    let bytes = AofRecord::ZAdd {
        key: "z".into(),
        members: vec![(f64::NAN, "m".into())],
    }
    .to_bytes()
    .unwrap();
    assert!(matches!(
        AofRecord::from_bytes(&bytes),
        Err(FormatError::InvalidData(_))
    ));
}

#[test]
fn zadd_allows_infinite_scores_round_trip() -> Result {
    let rec = AofRecord::ZAdd {
        key: "z".into(),
        members: vec![
            (f64::NEG_INFINITY, "lo".into()),
            (0.0, "mid".into()),
            (f64::INFINITY, "hi".into()),
        ],
    };
    let bytes = rec.to_bytes()?;
    assert_eq!(AofRecord::from_bytes(&bytes)?, rec);

    let dir = temp_dir();
    let path = dir.path().join("zinf.aof");
    {
        let mut writer = AofWriter::open(&path)?;
        writer.write_record(&rec)?;
        writer.sync()?;
    }
    let mut reader = AofReader::open(&path)?;
    assert_eq!(reader.read_record()?, Some(rec));
    assert_eq!(reader.read_record()?, None);
    Ok(())
}

#[test]
fn legacy_checkpoint_tag_decodes_as_u64_snapshot_id() {
    let mut buf = Vec::new();
    format::write_u8(&mut buf, TAG_CHECKPOINT_LEGACY).unwrap();
    format::write_u32(&mut buf, 0x1234_5678).unwrap();
    assert_eq!(
        AofRecord::from_bytes(&buf).unwrap(),
        AofRecord::Checkpoint {
            snapshot_id: 0x1234_5678
        }
    );
}

#[cfg(feature = "vector")]
#[test]
fn record_round_trip_vadd_high_dim() -> Result {
    let rec = AofRecord::VAdd {
        key: "vecs".into(),
        element: "e".into(),
        vector: vec![0.0; 1536], // typical embedding dimension
        metric: 1,               // l2
        quantization: 1,         // f16
        connectivity: 32,
        expansion_add: 128,
    };
    let bytes = rec.to_bytes()?;
    let decoded = AofRecord::from_bytes(&bytes)?;
    assert_eq!(rec, decoded);
    Ok(())
}

#[cfg(feature = "vector")]
#[test]
fn rejects_invalid_vadd_fields() {
    let base = || AofRecord::VAdd {
        key: "v".into(),
        element: "e".into(),
        vector: vec![1.0, 2.0],
        metric: 0,
        quantization: 0,
        connectivity: 16,
        expansion_add: 64,
    };

    let cases = [
        {
            let mut r = base();
            if let AofRecord::VAdd { vector, .. } = &mut r {
                vector.clear();
            }
            r
        },
        {
            let mut r = base();
            if let AofRecord::VAdd { vector, .. } = &mut r {
                vector[1] = f32::NAN;
            }
            r
        },
        {
            let mut r = base();
            if let AofRecord::VAdd { vector, .. } = &mut r {
                vector[0] = f32::INFINITY;
            }
            r
        },
        {
            let mut r = base();
            if let AofRecord::VAdd { metric, .. } = &mut r {
                *metric = 3;
            }
            r
        },
        {
            let mut r = base();
            if let AofRecord::VAdd { quantization, .. } = &mut r {
                *quantization = 3;
            }
            r
        },
        {
            let mut r = base();
            if let AofRecord::VAdd { connectivity, .. } = &mut r {
                *connectivity = format::MAX_PERSISTED_HNSW_PARAM + 1;
            }
            r
        },
        {
            let mut r = base();
            if let AofRecord::VAdd { expansion_add, .. } = &mut r {
                *expansion_add = format::MAX_PERSISTED_HNSW_PARAM + 1;
            }
            r
        },
    ];

    for rec in cases {
        let bytes = rec.to_bytes().unwrap();
        assert!(matches!(
            AofRecord::from_bytes(&bytes),
            Err(FormatError::InvalidData(_))
        ));
    }
}

#[cfg(feature = "encryption")]
mod encrypted {
    use super::*;
    use crate::encryption::EncryptionKey;

    type Result = std::result::Result<(), Box<dyn std::error::Error>>;

    fn test_key() -> EncryptionKey {
        EncryptionKey::from_bytes([0x42; 32])
    }

    fn del(key: &str) -> AofRecord {
        AofRecord::Del { key: key.into() }
    }

    #[test]
    fn encrypted_writer_reader_round_trip() -> Result {
        let dir = temp_dir();
        let path = dir.path().join("enc.aof");
        let key = test_key();

        let records = vec![
            AofRecord::Set {
                key: "a".into(),
                value: Bytes::from("1"),
                expire_ms: -1,
            },
            AofRecord::Del { key: "a".into() },
            AofRecord::LPush {
                key: "list".into(),
                values: vec![Bytes::from("x"), Bytes::from("y")],
            },
            AofRecord::ZAdd {
                key: "zs".into(),
                members: vec![(1.0, "m".into())],
            },
        ];

        {
            let mut writer = AofWriter::open_encrypted(&path, key.clone())?;
            for rec in &records {
                writer.write_record(rec)?;
            }
            writer.sync()?;
        }

        let mut reader = AofReader::open_encrypted(&path, &key)?;
        assert_eq!(reader.valid_len(), frame::ENCRYPTED_HEADER_LEN as u64);
        let mut got = Vec::new();
        while let Some(rec) = reader.read_record()? {
            got.push(rec);
        }
        assert_eq!(records, got);
        assert_eq!(reader.valid_len(), fs::metadata(&path)?.len());
        Ok(())
    }

    #[test]
    fn encrypted_aof_wrong_key_fails() -> Result {
        let dir = temp_dir();
        let path = dir.path().join("enc_bad.aof");
        let key = test_key();
        let wrong_key = EncryptionKey::from_bytes([0xFF; 32]);

        {
            let mut writer = AofWriter::open_encrypted(&path, key)?;
            writer.write_record(&AofRecord::Set {
                key: "k".into(),
                value: Bytes::from("v"),
                expire_ms: -1,
            })?;
            writer.sync()?;
        }

        let mut reader = AofReader::open_encrypted(&path, &wrong_key)?;
        let err = reader.read_record().unwrap_err();
        assert!(matches!(err, FormatError::DecryptionFailed));
        Ok(())
    }

    #[test]
    fn plaintext_file_refused_with_encryption_key() -> Result {
        let dir = temp_dir();
        let path = dir.path().join("plain.aof");
        {
            let mut writer = AofWriter::open(&path)?;
            writer.write_record(&AofRecord::Set {
                key: "k".into(),
                value: Bytes::from("v"),
                expire_ms: -1,
            })?;
            writer.sync()?;
        }

        // a plaintext file could have been swapped in for an encrypted one
        let err = AofReader::open_encrypted(&path, &test_key()).unwrap_err();
        assert!(matches!(err, FormatError::NotEncrypted));
        Ok(())
    }

    #[test]
    fn encrypted_file_without_key_returns_error() -> Result {
        let dir = temp_dir();
        let path = dir.path().join("enc_nokey.aof");
        let key = test_key();

        {
            let mut writer = AofWriter::open_encrypted(&path, key)?;
            writer.write_record(&AofRecord::Set {
                key: "k".into(),
                value: Bytes::from("v"),
                expire_ms: -1,
            })?;
            writer.sync()?;
        }

        let err = AofReader::open(&path).unwrap_err();
        assert!(matches!(err, FormatError::EncryptionRequired));
        Ok(())
    }

    #[test]
    fn switching_encryption_on_or_off_asks_for_a_rewrite() -> Result {
        let dir = temp_dir();
        let path = dir.path().join("switch.aof");
        {
            let mut writer = AofWriter::open(&path)?;
            writer.write_record(&del("k"))?;
            writer.sync()?;
            assert!(!writer.needs_rewrite());
        }

        let mut writer = AofWriter::open_encrypted(&path, test_key())?;
        assert!(writer.needs_rewrite());
        writer.truncate(7)?;
        assert!(!writer.needs_rewrite());
        drop(writer);

        assert!(!AofWriter::open_encrypted(&path, test_key())?.needs_rewrite());
        assert!(AofWriter::open(&path)?.needs_rewrite());
        Ok(())
    }

    #[test]
    fn encrypted_truncate_preserves_encryption() -> Result {
        let dir = temp_dir();
        let path = dir.path().join("enc_trunc.aof");
        let key = test_key();

        {
            let mut writer = AofWriter::open_encrypted(&path, key.clone())?;
            writer.write_record(&AofRecord::Set {
                key: "old".into(),
                value: Bytes::from("data"),
                expire_ms: -1,
            })?;
            writer.truncate(7)?;

            writer.write_record(&AofRecord::Set {
                key: "new".into(),
                value: Bytes::from("fresh"),
                expire_ms: -1,
            })?;
            writer.sync()?;
        }

        let mut reader = AofReader::open_encrypted(&path, &key)?;
        assert_eq!(
            reader.read_record()?,
            Some(AofRecord::Checkpoint { snapshot_id: 7 })
        );
        let rec = reader.read_record()?.unwrap();
        match rec {
            AofRecord::Set { key, .. } => assert_eq!(key, "new"),
            other => panic!("expected Set, got {other:?}"),
        }
        assert!(reader.read_record()?.is_none());
        Ok(())
    }

    #[test]
    fn reopened_encrypted_file_keeps_its_salt() -> Result {
        let dir = temp_dir();
        let path = dir.path().join("enc.aof");
        let key = test_key();
        for name in ["a", "b"] {
            let mut writer = AofWriter::open_encrypted(&path, key.clone())?;
            assert!(!writer.needs_rewrite());
            writer.write_record(&del(name))?;
            writer.sync()?;
        }

        let mut reader = AofReader::open_encrypted(&path, &key)?;
        assert_eq!(reader.read_record()?, Some(del("a")));
        assert_eq!(reader.read_record()?, Some(del("b")));
        Ok(())
    }

    #[test]
    fn record_copied_between_files_fails() -> Result {
        let dir = temp_dir();
        let key = test_key();
        let paths = [dir.path().join("1.aof"), dir.path().join("2.aof")];
        for path in &paths {
            let mut writer = AofWriter::open_encrypted(path, key.clone())?;
            writer.write_record(&del("a"))?;
            writer.sync()?;
        }

        // same header length, so the second file's record frame lines up
        // right after the first file's header and salt
        let header_len = frame::ENCRYPTED_HEADER_LEN;
        let first = fs::read(&paths[0])?;
        let second = fs::read(&paths[1])?;
        let spliced = [&first[..header_len], &second[header_len..]].concat();
        fs::write(&paths[0], spliced)?;

        let mut reader = AofReader::open_encrypted(&paths[0], &key)?;
        assert!(matches!(
            reader.read_record(),
            Err(FormatError::DecryptionFailed)
        ));
        Ok(())
    }

    #[test]
    fn encrypted_writer_with_needs_rewrite_refuses_writes_and_never_emits_plaintext() -> Result {
        let dir = temp_dir();
        let path = dir.path().join("switch_locked.aof");
        {
            let mut writer = AofWriter::open(&path)?;
            writer.write_record(&del("plain"))?;
            writer.sync()?;
        }
        let before = fs::read(&path)?;

        let mut writer = AofWriter::open_encrypted(&path, test_key())?;
        assert!(writer.needs_rewrite());
        let err = writer
            .write_record(&AofRecord::Set {
                key: "top_secret_key".into(),
                value: Bytes::from("top_secret_val"),
                expire_ms: -1,
            })
            .unwrap_err();
        assert!(matches!(err, FormatError::InvalidData(_)));
        writer.sync()?;
        // File must be completely unchanged — zero plaintext leaked.
        let after = fs::read(&path)?;
        assert_eq!(before, after);
        assert!(!after
            .windows(b"top_secret_key".len())
            .any(|w| w == b"top_secret_key"));
        Ok(())
    }

    #[test]
    fn encrypted_writer_on_torn_tail_sets_needs_rewrite_and_refuses_writes() -> Result {
        let dir = temp_dir();
        let path = dir.path().join("enc_torn.aof");
        let key = test_key();
        {
            let mut writer = AofWriter::open_encrypted(&path, key.clone())?;
            writer.write_record(&del("a"))?;
            writer.sync()?;
        }
        {
            let mut f = OpenOptions::new().append(true).open(&path)?;
            f.write_all(&[0x01, 0x02, 0x03])?;
        }

        let mut writer = AofWriter::open_encrypted(&path, key)?;
        assert!(writer.needs_rewrite());
        assert!(matches!(
            writer.write_record(&del("b")),
            Err(FormatError::InvalidData(_))
        ));
        writer.truncate(99)?;
        assert!(!writer.needs_rewrite());
        writer.write_record(&del("b"))?;
        writer.sync()?;
        Ok(())
    }

    #[test]
    fn shard_bound_encrypted_aof_round_trip_and_v6_upgrade() -> Result {
        let dir = temp_dir();
        let path = dir.path().join("shard-2.aof");
        let key = test_key();

        // Create shard-bound v7 AOF for shard 2.
        {
            let mut writer = AofWriter::open_encrypted_for_shard(&path, key.clone(), 2)?;
            assert!(!writer.needs_rewrite());
            writer.write_record(&del("k1"))?;
            writer.sync()?;
        }

        // Reopen for shard 2 and append.
        {
            let mut writer = AofWriter::open_encrypted_for_shard(&path, key.clone(), 2)?;
            assert!(!writer.needs_rewrite());
            writer.write_record(&del("k2"))?;
            writer.sync()?;
        }

        // Reading for shard 2 succeeds.
        let mut reader = AofReader::open_encrypted_for_shard(&path, &key, 2)?;
        assert_eq!(
            reader.valid_len(),
            frame::SHARD_BOUND_ENCRYPTED_HEADER_LEN as u64
        );
        assert_eq!(reader.read_record()?, Some(del("k1")));
        assert_eq!(reader.read_record()?, Some(del("k2")));
        assert_eq!(reader.read_record()?, None);

        // Reading for shard 3 fails immediately.
        assert!(matches!(
            AofReader::open_encrypted_for_shard(&path, &key, 3),
            Err(FormatError::InvalidData(_))
        ));

        // Opening a legacy v6 encrypted file with open_encrypted_for_shard:
        // reader accepts it, writer asks for rewrite, truncate upgrades to v7.
        let legacy_path = dir.path().join("legacy.aof");
        {
            let mut writer = AofWriter::open_encrypted(&legacy_path, key.clone())?;
            writer.write_record(&del("legacy_rec"))?;
            writer.sync()?;
        }
        {
            let mut reader = AofReader::open_encrypted_for_shard(&legacy_path, &key, 4)?;
            assert_eq!(reader.read_record()?, Some(del("legacy_rec")));
        }
        {
            let mut writer = AofWriter::open_encrypted_for_shard(&legacy_path, key.clone(), 4)?;
            assert!(writer.needs_rewrite());
            assert!(writer.write_record(&del("blocked")).is_err());
            writer.truncate_with_records(55, &[del("migrated")])?;
            assert!(!writer.needs_rewrite());
        }
        // Now it's v7 shard-bound to shard 4, so shard 5 is rejected.
        assert!(matches!(
            AofReader::open_encrypted_for_shard(&legacy_path, &key, 5),
            Err(FormatError::InvalidData(_))
        ));
        let mut reader = AofReader::open_encrypted_for_shard(&legacy_path, &key, 4)?;
        assert_eq!(
            reader.read_record()?,
            Some(AofRecord::Checkpoint { snapshot_id: 55 })
        );
        assert_eq!(reader.read_record()?, Some(del("migrated")));
        assert_eq!(reader.read_record()?, None);
        Ok(())
    }

    #[test]
    fn encrypted_writer_needs_rekey_and_enforces_frame_limit_until_truncate() -> Result {
        let dir = temp_dir();
        let path = dir.path().join("rekey.aof");
        let key = test_key();

        let mut writer = AofWriter::open_encrypted_for_shard(&path, key.clone(), 0)?;
        assert!(!writer.needs_rekey());

        writer.codec.set_next_for_test(REKEY_THRESHOLD_FRAMES - 1);
        assert!(!writer.needs_rekey());
        writer.write_record(&del("at_threshold"))?;
        assert!(writer.needs_rekey());

        writer.codec.set_next_for_test(MAX_ENCRYPTED_FRAMES);
        let err = writer.write_record(&del("over_limit")).unwrap_err();
        assert!(matches!(err, FormatError::Encryption(_)));

        // Truncate rotates to a fresh salt and resets frame counter.
        writer.truncate(1234)?;
        assert!(!writer.needs_rekey());
        writer.write_record(&del("fresh_subkey"))?;
        writer.sync()?;
        drop(writer);

        let mut reader = AofReader::open_encrypted_for_shard(&path, &key, 0)?;
        assert_eq!(
            reader.read_record()?,
            Some(AofRecord::Checkpoint { snapshot_id: 1234 })
        );
        assert_eq!(reader.read_record()?, Some(del("fresh_subkey")));
        assert_eq!(reader.read_record()?, None);
        Ok(())
    }

    #[test]
    fn encrypted_flush_shrinks_oversized_pending_and_scratch_buffers() -> Result {
        let dir = temp_dir();
        let path = dir.path().join("enc_shrink.aof");
        let mut writer = AofWriter::open_encrypted_for_shard(&path, test_key(), 0)?;
        writer.write_record(&AofRecord::Set {
            key: "big".into(),
            value: Bytes::from(vec![b'e'; 512 * 1024]),
            expire_ms: -1,
        })?;
        assert!(writer.pending.capacity() > MAX_RETAINED_BUF_CAP);
        assert!(writer.scratch.capacity() > MAX_RETAINED_BUF_CAP);
        writer.flush()?;
        assert!(writer.pending.capacity() <= MAX_RETAINED_BUF_CAP);
        assert!(writer.scratch.capacity() <= MAX_RETAINED_BUF_CAP);
        Ok(())
    }
}

/// A file that accepts `room` more bytes, then fails a write part way, as a
/// full disk does.
struct FillingFile {
    data: Vec<u8>,
    room: usize,
}

impl Write for FillingFile {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if self.room == 0 {
            return Err(std::io::Error::other("no space left"));
        }
        let n = buf.len().min(self.room);
        self.data.extend_from_slice(&buf[..n]);
        self.room -= n;
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl AppendFile for FillingFile {
    fn set_len(&self, _len: u64) -> std::io::Result<()> {
        Ok(())
    }
}

impl FillingFile {
    fn cut(&mut self, len: u64) {
        self.data.truncate(len as usize);
    }
}

#[test]
fn a_failed_write_keeps_the_records_and_leaves_whole_records_only() {
    let mut file = FillingFile {
        data: b"header".to_vec(),
        room: 3,
    };
    let mut pending = b"record".to_vec();
    let (mut written_len, mut torn) = (6, false);

    // the write stops part way through the record
    assert!(append_whole(&mut file, &mut pending, &mut written_len, &mut torn).is_err());
    assert_eq!(file.data, b"headerrec");
    file.cut(written_len); // what set_len did
    assert_eq!(file.data, b"header");
    assert_eq!(pending, b"record", "the record stays queued");
    assert!(!torn);

    // once there is room again, the retry writes the whole record
    file.room = 100;
    append_whole(&mut file, &mut pending, &mut written_len, &mut torn).unwrap();
    assert_eq!(file.data, b"headerrecord");
    assert_eq!(written_len, 12);
    assert!(pending.is_empty());
}

#[cfg(target_os = "linux")]
#[test]
fn truncate_works_when_the_old_file_cannot_be_written() -> Result {
    let dir = temp_dir();
    let path = dir.path().join("full.aof");
    let mut writer = AofWriter::open(&path)?;
    writer.write_record(&AofRecord::Del { key: "k".into() })?;
    // every write to /dev/full fails with "no space left on device"
    writer.file = OpenOptions::new().append(true).open("/dev/full")?;
    assert!(writer.flush().is_err());

    writer.truncate(7)?;
    let mut reader = AofReader::open(&path)?;
    assert_eq!(
        reader.read_record()?,
        Some(AofRecord::Checkpoint { snapshot_id: 7 })
    );
    assert_eq!(reader.read_record()?, None, "the queued record was dropped");
    Ok(())
}

#[test]
fn records_reach_the_file_only_when_flushed() -> Result {
    let dir = temp_dir();
    let path = dir.path().join("q.aof");
    let mut writer = AofWriter::open(&path)?;
    let header_len = fs::metadata(&path)?.len();
    writer.write_record(&AofRecord::Del { key: "k".into() })?;
    assert_eq!(fs::metadata(&path)?.len(), header_len);
    writer.flush()?;
    assert!(fs::metadata(&path)?.len() > header_len);
    Ok(())
}

#[test]
fn dropping_the_writer_flushes_queued_records() -> Result {
    let dir = temp_dir();
    let path = dir.path().join("d.aof");
    let mut writer = AofWriter::open(&path)?;
    writer.write_record(&AofRecord::Del { key: "k".into() })?;
    drop(writer);
    let mut reader = AofReader::open(&path)?;
    assert_eq!(
        reader.read_record()?,
        Some(AofRecord::Del { key: "k".into() })
    );
    Ok(())
}

#[test]
fn appends_after_a_truncate_land_in_the_new_file() -> Result {
    let dir = temp_dir();
    let path = dir.path().join("t.aof");
    let mut writer = AofWriter::open(&path)?;
    writer.write_record(&AofRecord::Del { key: "old".into() })?;
    writer.truncate(7)?;
    writer.write_record(&AofRecord::Del { key: "new".into() })?;
    writer.sync()?;

    let mut reader = AofReader::open(&path)?;
    assert_eq!(
        reader.read_record()?,
        Some(AofRecord::Checkpoint { snapshot_id: 7 })
    );
    assert_eq!(
        reader.read_record()?,
        Some(AofRecord::Del { key: "new".into() })
    );
    assert_eq!(reader.read_record()?, None);
    assert!(!path.with_extension("aof.tmp").exists());
    Ok(())
}

#[test]
fn a_file_in_an_older_layout_is_refused_and_rewritten() -> Result {
    let dir = temp_dir();
    let path = dir.path().join("old.aof");
    // a version 2 header, the layout before frames
    fs::write(&path, b"EAOF\x02")?;
    assert!(matches!(
        AofReader::open(&path),
        Err(FormatError::UnsupportedVersion(2))
    ));

    let mut writer = AofWriter::open(&path)?;
    assert!(writer.needs_rewrite());
    assert!(writer
        .write_record(&AofRecord::Del {
            key: "blocked".into()
        })
        .is_err());
    writer.truncate(7)?;
    writer.write_record(&AofRecord::Del { key: "k".into() })?;
    drop(writer);
    let mut reader = AofReader::open(&path)?;
    assert_eq!(
        reader.read_record()?,
        Some(AofRecord::Checkpoint { snapshot_id: 7 })
    );
    Ok(())
}

#[test]
fn truncate_with_records_writes_checkpoint_and_initial_records_atomically() -> Result {
    let dir = temp_dir();
    let path = dir.path().join("atomic_trunc.aof");
    let initial = vec![
        AofRecord::Set {
            key: "schema_a".into(),
            value: Bytes::from("desc_a"),
            expire_ms: -1,
        },
        AofRecord::Set {
            key: "schema_b".into(),
            value: Bytes::from("desc_b"),
            expire_ms: -1,
        },
    ];

    {
        let mut writer = AofWriter::open(&path)?;
        writer.write_record(&AofRecord::Del { key: "old".into() })?;
        writer.truncate_with_records(42, &initial)?;
        writer.write_record(&AofRecord::Del {
            key: "after".into(),
        })?;
        writer.sync()?;
    }

    let mut reader = AofReader::open(&path)?;
    assert_eq!(
        reader.read_record()?,
        Some(AofRecord::Checkpoint { snapshot_id: 42 })
    );
    assert_eq!(reader.read_record()?, Some(initial[0].clone()));
    assert_eq!(reader.read_record()?, Some(initial[1].clone()));
    assert_eq!(
        reader.read_record()?,
        Some(AofRecord::Del {
            key: "after".into(),
        })
    );
    assert_eq!(reader.read_record()?, None);
    assert!(!path.with_extension("aof.tmp").exists());
    Ok(())
}

#[test]
fn opening_plain_aof_with_torn_tail_sets_needs_rewrite_and_refuses_writes() -> Result {
    let dir = temp_dir();
    let path = dir.path().join("plain_torn.aof");
    {
        let mut writer = AofWriter::open(&path)?;
        writer.write_record(&AofRecord::Del { key: "a".into() })?;
        writer.sync()?;
    }
    {
        let mut file = OpenOptions::new().append(true).open(&path)?;
        file.write_all(&[1, 2, 3])?;
    }

    let mut writer = AofWriter::open(&path)?;
    assert!(writer.needs_rewrite());
    assert!(matches!(
        writer.write_record(&AofRecord::Del { key: "b".into() }),
        Err(FormatError::InvalidData(_))
    ));
    writer.truncate(10)?;
    assert!(!writer.needs_rewrite());
    writer.write_record(&AofRecord::Del { key: "b".into() })?;
    writer.sync()?;
    Ok(())
}

#[test]
fn flush_shrinks_oversized_writer_buffers() -> Result {
    let dir = temp_dir();
    let path = dir.path().join("shrink.aof");
    let mut writer = AofWriter::open(&path)?;
    writer.write_record(&AofRecord::Set {
        key: "big".into(),
        value: Bytes::from(vec![b'a'; 512 * 1024]),
        expire_ms: -1,
    })?;
    assert!(writer.pending.capacity() > MAX_RETAINED_BUF_CAP);
    writer.flush()?;
    assert!(writer.pending.capacity() <= MAX_RETAINED_BUF_CAP);
    Ok(())
}

#[test]
fn opening_zero_byte_aof_initializes_header_atomically() -> Result {
    let dir = temp_dir();
    let path = dir.path().join("zero.aof");
    fs::write(&path, b"")?;

    {
        let mut writer = AofWriter::open(&path)?;
        assert!(!writer.needs_rewrite());
        assert!(!path.with_extension("aof.tmp").exists());
        writer.write_record(&AofRecord::Del { key: "ok".into() })?;
        writer.sync()?;
    }

    let mut reader = AofReader::open(&path)?;
    assert_eq!(
        reader.read_record()?,
        Some(AofRecord::Del { key: "ok".into() })
    );
    assert_eq!(reader.read_record()?, None);
    Ok(())
}

#[test]
fn pfsetregisters_rejects_invalid_length_and_encrypted_v7_roundtrips() -> Result {
    // Reject wrong length on encode
    let bad = AofRecord::PfSetRegisters {
        key: "h".into(),
        registers: Bytes::from_static(b"too short"),
    };
    assert!(matches!(bad.to_bytes(), Err(FormatError::InvalidData(_))));

    // Reject wrong length on decode (short & OOM attempt)
    for bad_len in [0u32, 16, (crate::HLL_DENSE_SIZE - 1) as u32, u32::MAX] {
        let mut raw = vec![TAG_PFSETREGISTERS, 1, 0, 0, 0, b'h'];
        raw.extend_from_slice(&bad_len.to_le_bytes());
        assert!(matches!(
            AofRecord::from_bytes(&raw),
            Err(FormatError::InvalidData(_))
        ));
    }

    #[cfg(feature = "encryption")]
    {
        let dir = temp_dir();
        let path = dir.path().join("hll_v7.aof");
        let key = crate::encryption::EncryptionKey::from_bytes([0x99; 32]);
        let pfadd = AofRecord::PfAdd {
            key: "h1".into(),
            elements: vec![Bytes::from_static(b"alpha"), Bytes::from_static(b"beta")],
        };
        let pfset = AofRecord::PfSetRegisters {
            key: "h2".into(),
            registers: Bytes::from(vec![0x12u8; crate::HLL_DENSE_SIZE]),
        };
        {
            let mut writer = AofWriter::open_encrypted_for_shard(&path, key.clone(), 2)?;
            writer.write_record(&pfadd)?;
            writer.write_record(&pfset)?;
            writer.sync()?;
        }
        let mut reader = AofReader::open_encrypted_for_shard(&path, &key, 2)?;
        assert_eq!(reader.read_record()?, Some(pfadd));
        assert_eq!(reader.read_record()?, Some(pfset));
        assert_eq!(reader.read_record()?, None);
    }

    Ok(())
}

#[test]
fn write_records_rolls_back_pending_buffer_and_frame_counter_on_mid_batch_error() -> Result {
    let dir = temp_dir();
    let path = dir.path().join("rollback.aof");

    let good = AofRecord::Set {
        key: "kept".into(),
        value: Bytes::from("v1"),
        expire_ms: -1,
    };
    let bad = AofRecord::PfSetRegisters {
        key: "bad_hll".into(),
        registers: Bytes::from_static(b"wrong_length"),
    };
    let after = AofRecord::Del {
        key: "after".into(),
    };

    {
        let mut writer = AofWriter::open(&path)?;
        writer.write_record(&good)?;
        let len_before = writer.pending.len();

        // Record 0 succeeds, record 1 fails -> pending MUST roll back to len_before
        // so Drop never flushes a truncated batch suffix.
        let err = writer
            .write_records(&[AofRecord::Checkpoint { snapshot_id: 99 }, bad.clone()])
            .unwrap_err();
        assert!(matches!(err, FormatError::InvalidData(_)));
        assert_eq!(writer.pending.len(), len_before);

        writer.write_record(&after)?;
        // Let Drop flush & sync.
    }

    let mut reader = AofReader::open(&path)?;
    assert_eq!(reader.read_record()?, Some(good));
    assert_eq!(reader.read_record()?, Some(after));
    assert_eq!(reader.read_record()?, None);

    #[cfg(feature = "encryption")]
    {
        let enc_path = dir.path().join("rollback_enc.aof");
        let key = crate::encryption::EncryptionKey::from_bytes([0x3C; 32]);
        let g = AofRecord::Del { key: "k0".into() };
        let after_ok = AofRecord::Del { key: "k1".into() };
        {
            let mut writer = AofWriter::open_encrypted_for_shard(&enc_path, key.clone(), 0)?;
            writer.write_record(&g)?;
            let len_before = writer.pending.len();
            let pos_before = writer.codec.position();

            // Mid-batch failure must roll back BOTH pending bytes AND encrypted
            // frame position so subsequent sealed records still decrypt at `pos_before`.
            let err = writer
                .write_records(&[AofRecord::Checkpoint { snapshot_id: 77 }, bad])
                .unwrap_err();
            assert!(matches!(err, FormatError::InvalidData(_)));
            assert_eq!(writer.pending.len(), len_before);
            assert_eq!(writer.codec.position(), pos_before);

            // Also test hitting MAX_ENCRYPTED_FRAMES mid-batch.
            writer.sync()?;
            writer.codec.set_next_for_test(MAX_ENCRYPTED_FRAMES - 1);
            let pos_near_limit = writer.codec.position();
            let err = writer
                .write_records(&[
                    AofRecord::Checkpoint { snapshot_id: 88 },
                    AofRecord::Del { key: "over".into() },
                ])
                .unwrap_err();
            assert!(matches!(err, FormatError::Encryption(_)));
            assert!(writer.pending.is_empty());
            assert_eq!(writer.codec.position(), pos_near_limit);

            // Restore real position and verify appending works cleanly.
            writer.codec.set_next_for_test(pos_before);
            writer.write_record(&after_ok)?;
            writer.sync_all()?;
        }

        let mut reader = AofReader::open_encrypted_for_shard(&enc_path, &key, 0)?;
        assert_eq!(reader.read_record()?, Some(g));
        assert_eq!(reader.read_record()?, Some(after_ok));
        assert_eq!(reader.read_record()?, None);
    }

    Ok(())
}

#[test]
fn streaming_stage_and_install_staged_round_trip_plain_and_encrypted() -> Result {
    let dir = temp_dir();
    let path = dir.path().join("shard-0.aof");

    let schema = AofRecord::Set {
        key: "schema_marker".into(),
        value: Bytes::from("v0"),
        expire_ms: -1,
    };
    let post: Vec<AofRecord> = (0..500)
        .map(|i| AofRecord::Set {
            key: format!("k:{i}"),
            value: Bytes::from(vec![b'x'; 512]),
            expire_ms: -1,
        })
        .collect();
    let tail = vec![
        AofRecord::Incr { key: "tail".into() },
        AofRecord::Del { key: "k:0".into() },
    ];
    let after_install = AofRecord::Incr { key: "tail".into() };

    {
        let mut writer = AofWriter::open(&path)?;
        writer.write_record(&AofRecord::Del { key: "old".into() })?;
        writer.sync()?;

        let staged = writer
            .rewrite_target()
            .stage(42, std::slice::from_ref(&schema), &post)?;
        assert!(path.with_extension("aof.tmp").exists());
        writer.install_staged(staged, &tail)?;
        assert!(!path.with_extension("aof.tmp").exists());

        writer.write_record(&after_install)?;
        writer.sync_all()?;
    }

    let mut reader = AofReader::open(&path)?;
    assert_eq!(
        reader.read_record()?,
        Some(AofRecord::Checkpoint { snapshot_id: 42 })
    );
    assert_eq!(reader.read_record()?, Some(schema.clone()));
    for expected in &post {
        assert_eq!(reader.read_record()?, Some(expected.clone()));
    }
    for expected in &tail {
        assert_eq!(reader.read_record()?, Some(expected.clone()));
    }
    assert_eq!(reader.read_record()?, Some(after_install.clone()));
    assert_eq!(reader.read_record()?, None);

    // Dropping an uninstalled StagedAof cleans up `.aof.tmp` and preserves live AOF.
    {
        let writer = AofWriter::open(&path)?;
        let staged = writer.rewrite_target().stage(99, &[], &[])?;
        assert!(path.with_extension("aof.tmp").exists());
        drop(staged);
        assert!(!path.with_extension("aof.tmp").exists());
    }

    #[cfg(feature = "encryption")]
    {
        let enc_path = dir.path().join("shard-1.aof");
        let key = crate::encryption::EncryptionKey::from_bytes([0x6B; 32]);
        {
            let mut writer = AofWriter::open_encrypted_for_shard(&enc_path, key.clone(), 1)?;
            writer.write_record(&AofRecord::Del { key: "old".into() })?;
            writer.sync()?;

            let staged =
                writer
                    .rewrite_target()
                    .stage(777, std::slice::from_ref(&schema), &post[..100])?;
            writer.install_staged(staged, &tail)?;
            writer.write_record(&after_install)?;
            writer.sync_all()?;
        }

        let mut reader = AofReader::open_encrypted_for_shard(&enc_path, &key, 1)?;
        assert_eq!(
            reader.read_record()?,
            Some(AofRecord::Checkpoint { snapshot_id: 777 })
        );
        assert_eq!(reader.read_record()?, Some(schema));
        for expected in &post[..100] {
            assert_eq!(reader.read_record()?, Some(expected.clone()));
        }
        for expected in &tail {
            assert_eq!(reader.read_record()?, Some(expected.clone()));
        }
        assert_eq!(reader.read_record()?, Some(after_install));
        assert_eq!(reader.read_record()?, None);
    }

    Ok(())
}

#[cfg(unix)]
#[test]
fn aof_tmp_replaces_preexisting_0644_file_and_symlink_with_0600_regular_file() -> Result {
    use std::os::unix::fs::{symlink, PermissionsExt};

    let dir = temp_dir();
    let path = dir.path().join("shard-0.aof");
    let tmp_path = path.with_extension("aof.tmp");

    // Pre-existing 0o644 `.aof.tmp` during initial atomic creation must be
    // replaced by a fresh 0o600 regular file.
    fs::write(&tmp_path, b"stale-aof-tmp")?;
    fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o644))?;

    {
        let mut writer = AofWriter::open(&path)?;
        writer.write_record(&AofRecord::Set {
            key: "k1".into(),
            value: Bytes::from("v1"),
            expire_ms: -1,
        })?;
        writer.sync_all()?;
    }
    let aof_meta = fs::symlink_metadata(&path)?;
    assert!(aof_meta.is_file());
    assert_eq!(aof_meta.permissions().mode() & 0o777, 0o600);

    // Pre-existing symlink at `.aof.tmp` during staged rewrite must be unlinked
    // without modifying the symlink target.
    let target = dir.path().join("victim.txt");
    fs::write(&target, b"do-not-modify")?;
    symlink(&target, &tmp_path)?;

    {
        let mut writer = AofWriter::open(&path)?;
        let staged = writer.rewrite_target().stage(42, &[], &[])?;
        let staged_meta = fs::symlink_metadata(&tmp_path)?;
        assert!(staged_meta.is_file());
        assert!(!staged_meta.file_type().is_symlink());
        assert_eq!(staged_meta.permissions().mode() & 0o777, 0o600);
        writer.install_staged(staged, &[])?;
    }

    assert_eq!(fs::read(&target)?, b"do-not-modify");
    let final_meta = fs::symlink_metadata(&path)?;
    assert!(final_meta.is_file());
    assert!(!final_meta.file_type().is_symlink());
    assert_eq!(final_meta.permissions().mode() & 0o777, 0o600);
    Ok(())
}

#[cfg(feature = "encryption")]
#[test]
fn encrypted_writer_reports_frame_limit_reached_and_clears_after_staged_install() -> Result {
    use crate::encryption::EncryptionKey;

    let dir = temp_dir();
    let path = dir.path().join("shard-0.aof");
    let key = EncryptionKey::from_bytes([0xAB; 32]);
    let mut writer = AofWriter::open_encrypted_for_shard(&path, key, 0)?;

    assert!(!writer.is_frame_limit_reached());
    writer.codec.set_next_for_test(MAX_ENCRYPTED_FRAMES - 1);
    assert!(!writer.is_frame_limit_reached());

    writer.write_record(&AofRecord::Del { key: "last".into() })?;
    assert!(writer.is_frame_limit_reached());
    assert!(writer.needs_rekey());

    // Further writes fail cleanly once the limit is reached.
    assert!(writer
        .write_record(&AofRecord::Del { key: "over".into() })
        .is_err());

    // Installing a freshly staged AOF resets the frame counter under a new salt.
    let staged = writer.rewrite_target().stage(99, &[], &[])?;
    writer.install_staged(staged, &[])?;
    assert!(!writer.is_frame_limit_reached());
    assert!(!writer.needs_rekey());
    writer.write_record(&AofRecord::Del {
        key: "after".into(),
    })?;
    writer.sync_all()?;
    Ok(())
}
