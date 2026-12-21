//! Deterministic fuzz and corruption regression tests for `ember-persistence`.
//!
//! Uses a fixed-seed xorshift64 PRNG (zero extra dependencies) to exercise
//! truncation, single-bit corruption, OOM-attempt headers, and random byte
//! mutations across `AofRecord`, `AofReader`, `SnapValue`,
//! `read_snapshot_from_bytes`, and `SnapshotReader` (both plaintext and
//! AES-256-GCM encrypted when the `encryption` feature is enabled).

use std::collections::{HashMap, HashSet, VecDeque};
use std::fs;
use std::path::Path;

use bytes::Bytes;
use ember_persistence::aof::{AofReader, AofRecord, AofWriter};
#[cfg(feature = "encryption")]
use ember_persistence::encryption::EncryptionKey;
use ember_persistence::snapshot::{
    deserialize_snap_value, read_snapshot_from_bytes, serialize_snap_value, write_snapshot_bytes,
    SnapEntry, SnapValue, SnapshotReader, SnapshotWriter,
};
use ember_persistence::FormatError;

/// Deterministic xorshift64 PRNG for reproducible fuzz regression runs.
struct XorShift64(u64);

impl XorShift64 {
    const fn new(seed: u64) -> Self {
        Self(if seed == 0 {
            0xA0F5_5A49_1234_5678
        } else {
            seed
        })
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn next_u8(&mut self) -> u8 {
        self.next_u64() as u8
    }

    fn next_usize(&mut self, bound: usize) -> usize {
        if bound <= 1 {
            0
        } else {
            (self.next_u64() as usize) % bound
        }
    }

    fn random_bytes(&mut self, max_len: usize) -> Vec<u8> {
        let len = self.next_usize(max_len + 1);
        (0..len).map(|_| self.next_u8()).collect()
    }

    fn mutate(&mut self, base: &[u8]) -> Vec<u8> {
        let mut out = base.to_vec();
        let ops = 1 + self.next_usize(4);
        for _ in 0..ops {
            match self.next_usize(5) {
                0 if !out.is_empty() => {
                    let idx = self.next_usize(out.len());
                    out[idx] ^= 1u8 << self.next_usize(8);
                }
                1 if !out.is_empty() => {
                    let idx = self.next_usize(out.len());
                    out[idx] = match self.next_usize(5) {
                        0 => 0x00,
                        1 => 0xff,
                        2 => 0x7f,
                        3 => 0x80,
                        _ => self.next_u8(),
                    };
                }
                2 if !out.is_empty() => {
                    let new_len = self.next_usize(out.len());
                    out.truncate(new_len);
                }
                3 if out.len() > 1 => {
                    let start = self.next_usize(out.len());
                    let del = 1 + self.next_usize((out.len() - start).min(8));
                    out.drain(start..start + del);
                }
                4 if out.len() < 1024 => {
                    let idx = self.next_usize(out.len() + 1);
                    let extra = self.random_bytes(8);
                    out.splice(idx..idx, extra);
                }
                _ => {}
            }
        }
        out
    }
}

fn full_aof_record_corpus() -> Vec<AofRecord> {
    #[allow(unused_mut)]
    let mut records = vec![
        AofRecord::Set {
            key: "str:key".into(),
            value: Bytes::from_static(b"hello\x00world"),
            expire_ms: -1,
        },
        AofRecord::Set {
            key: "str:ttl".into(),
            value: Bytes::from_static(b"expiring"),
            expire_ms: 60_000,
        },
        AofRecord::Del {
            key: "str:key".into(),
        },
        AofRecord::Expire {
            key: "k".into(),
            seconds: 120,
        },
        AofRecord::LPush {
            key: "list".into(),
            values: vec![Bytes::from_static(b"a"), Bytes::from_static(b"b")],
        },
        AofRecord::RPush {
            key: "list".into(),
            values: vec![Bytes::from_static(b"c")],
        },
        AofRecord::LPop { key: "list".into() },
        AofRecord::RPop { key: "list".into() },
        AofRecord::LSet {
            key: "list".into(),
            index: -1,
            value: Bytes::from_static(b"z"),
        },
        AofRecord::LTrim {
            key: "list".into(),
            start: 0,
            stop: 10,
        },
        AofRecord::LInsert {
            key: "list".into(),
            before: true,
            pivot: Bytes::from_static(b"b"),
            value: Bytes::from_static(b"x"),
        },
        AofRecord::LRem {
            key: "list".into(),
            count: -2,
            value: Bytes::from_static(b"x"),
        },
        AofRecord::ZAdd {
            key: "zset".into(),
            members: vec![(1.5, "alpha".into()), (-42.25, "beta".into())],
        },
        AofRecord::ZRem {
            key: "zset".into(),
            members: vec!["alpha".into()],
        },
        AofRecord::Persist { key: "k".into() },
        AofRecord::Pexpire {
            key: "k".into(),
            milliseconds: 5_000,
        },
        AofRecord::Pexpireat {
            key: "k".into(),
            timestamp_ms: 1_700_000_000_000,
        },
        AofRecord::Incr { key: "cnt".into() },
        AofRecord::Decr { key: "cnt".into() },
        AofRecord::HSet {
            key: "hash".into(),
            fields: vec![
                ("f1".into(), Bytes::from_static(b"v1")),
                ("f2".into(), Bytes::from_static(b"v2")),
            ],
        },
        AofRecord::HDel {
            key: "hash".into(),
            fields: vec!["f1".into()],
        },
        AofRecord::HIncrBy {
            key: "hash".into(),
            field: "n".into(),
            delta: -7,
        },
        AofRecord::SAdd {
            key: "set".into(),
            members: vec!["m1".into(), "m2".into()],
        },
        AofRecord::SRem {
            key: "set".into(),
            members: vec!["m1".into()],
        },
        AofRecord::IncrBy {
            key: "cnt".into(),
            delta: 42,
        },
        AofRecord::DecrBy {
            key: "cnt".into(),
            delta: 13,
        },
        AofRecord::Append {
            key: "s".into(),
            value: Bytes::from_static(b"tail"),
        },
        AofRecord::SetRange {
            key: "s".into(),
            offset: 4,
            value: Bytes::from_static(b"patch"),
        },
        AofRecord::SetBit {
            key: "bits".into(),
            offset: 17,
            value: 1,
        },
        AofRecord::BitOp {
            op: 2,
            dest: "bits:out".into(),
            keys: vec!["bits".into(), "bits:2".into()],
        },
        AofRecord::Rename {
            key: "old".into(),
            newkey: "new".into(),
        },
        AofRecord::Copy {
            source: "src".into(),
            destination: "dst".into(),
            replace: true,
        },
        AofRecord::SetExpireAt {
            key: "deadline".into(),
            value: Bytes::from_static(b"val"),
            timestamp_ms: 1_800_000_000_000,
        },
        AofRecord::FlushAll,
        AofRecord::Checkpoint {
            snapshot_id: 0xDEAD_BEEF_CAFE_BABE,
        },
        AofRecord::Restore {
            key: "restored".into(),
            ttl_ms: 30_000,
            data: Bytes::from_static(b"\x00\x02\x00\x00\x00hi"),
        },
        AofRecord::PfAdd {
            key: "hll".into(),
            elements: vec![Bytes::from_static(b"a"), Bytes::from_static(b"\x00b")],
        },
        AofRecord::PfSetRegisters {
            key: "hll:merged".into(),
            registers: Bytes::from(vec![0x15u8; ember_persistence::HLL_DENSE_SIZE]),
        },
    ];

    #[cfg(feature = "vector")]
    {
        records.push(AofRecord::VAdd {
            key: "vecs".into(),
            element: "doc1".into(),
            vector: vec![0.25, -0.5, 0.75, 1.0],
            metric: 0,
            quantization: 0,
            connectivity: 16,
            expansion_add: 64,
        });
        records.push(AofRecord::VRem {
            key: "vecs".into(),
            element: "doc1".into(),
        });
    }

    #[cfg(feature = "protobuf")]
    {
        records.push(AofRecord::ProtoSet {
            key: "proto:1".into(),
            type_name: "acme.User".into(),
            data: Bytes::from_static(b"\x0a\x03bob"),
            expire_ms: -1,
        });
        records.push(AofRecord::ProtoRegister {
            name: "user_schema".into(),
            descriptor: Bytes::from_static(b"\x0a\x04test"),
        });
    }

    records
}

fn compact_aof_records() -> Vec<AofRecord> {
    vec![
        AofRecord::Checkpoint {
            snapshot_id: 0x0102_0304_0506_0708,
        },
        AofRecord::Set {
            key: "k1".into(),
            value: Bytes::from_static(b"alpha"),
            expire_ms: -1,
        },
        AofRecord::HSet {
            key: "h1".into(),
            fields: vec![("f".into(), Bytes::from_static(b"v"))],
        },
        AofRecord::IncrBy {
            key: "c".into(),
            delta: 9,
        },
        AofRecord::Del { key: "k1".into() },
    ]
}

fn full_snap_entries() -> Vec<SnapEntry> {
    #[allow(unused_mut)]
    let mut entries = vec![
        SnapEntry {
            key: "s".into(),
            value: SnapValue::String(Bytes::from_static(b"hello\x00world")),
            expires_at_ms: 0,
        },
        SnapEntry {
            key: "l".into(),
            value: SnapValue::List(VecDeque::from([
                Bytes::from_static(b"one"),
                Bytes::from_static(b"two"),
            ])),
            expires_at_ms: 1_900_000_000_000,
        },
        SnapEntry {
            key: "z".into(),
            value: SnapValue::SortedSet(vec![(1.0, "a".into()), (2.5, "b".into())]),
            expires_at_ms: 0,
        },
        SnapEntry {
            key: "h".into(),
            value: SnapValue::Hash(HashMap::from([
                ("k1".into(), Bytes::from_static(b"v1")),
                ("k2".into(), Bytes::from_static(b"v2")),
            ])),
            expires_at_ms: 0,
        },
        SnapEntry {
            key: "set".into(),
            value: SnapValue::Set(HashSet::from(["x".into(), "y".into()])),
            expires_at_ms: 0,
        },
        SnapEntry {
            key: "hll".into(),
            value: SnapValue::HyperLogLog(Bytes::from(vec![
                0x2Au8;
                ember_persistence::HLL_DENSE_SIZE
            ])),
            expires_at_ms: 0,
        },
    ];

    #[cfg(feature = "vector")]
    entries.push(SnapEntry {
        key: "vec".into(),
        value: SnapValue::Vector {
            metric: 0,
            quantization: 0,
            connectivity: 16,
            expansion_add: 64,
            dim: 3,
            elements: vec![("e1".into(), vec![1.0, 0.0, -1.0])],
        },
        expires_at_ms: 0,
    });

    #[cfg(feature = "protobuf")]
    entries.push(SnapEntry {
        key: "proto".into(),
        value: SnapValue::Proto {
            type_name: "acme.Item".into(),
            data: Bytes::from_static(b"\x08\x2a"),
        },
        expires_at_ms: 0,
    });

    entries
}

fn compact_snap_entries() -> Vec<SnapEntry> {
    vec![
        SnapEntry {
            key: "k1".into(),
            value: SnapValue::String(Bytes::from_static(b"val1")),
            expires_at_ms: 0,
        },
        SnapEntry {
            key: "k2".into(),
            value: SnapValue::List(VecDeque::from([Bytes::from_static(b"a")])),
            expires_at_ms: 99_999,
        },
        SnapEntry {
            key: "k3".into(),
            value: SnapValue::Set(HashSet::from(["m".into()])),
            expires_at_ms: 0,
        },
    ]
}

fn read_all_aof(reader: &mut AofReader) -> Result<Vec<AofRecord>, FormatError> {
    let mut out = Vec::new();
    while let Some(rec) = reader.read_record()? {
        out.push(rec);
    }
    Ok(out)
}

fn read_all_snap_plaintext(path: &Path) -> Result<(u16, Vec<SnapEntry>, u64), FormatError> {
    let mut reader = SnapshotReader::open(path)?;
    let shard_id = reader.shard_id;
    let mut entries = Vec::new();
    while let Some(entry) = reader.read_entry()? {
        entries.push(entry);
    }
    let id = reader.verify_footer()?;
    Ok((shard_id, entries, id))
}

#[cfg(feature = "encryption")]
fn read_all_snap_encrypted(
    path: &Path,
    key: &EncryptionKey,
) -> Result<(u16, Vec<SnapEntry>, u64), FormatError> {
    let mut reader = SnapshotReader::open_encrypted(path, key)?;
    let shard_id = reader.shard_id;
    let mut entries = Vec::new();
    while let Some(entry) = reader.read_entry()? {
        entries.push(entry);
    }
    let id = reader.verify_footer()?;
    Ok((shard_id, entries, id))
}

#[test]
fn fuzz_aof_record_decode_truncation_and_mutations() {
    let mut rng = XorShift64::new(0xA0F1_0001);
    let corpus = full_aof_record_corpus();
    let mut encoded_corpus = Vec::with_capacity(corpus.len());

    for record in &corpus {
        let bytes = record.to_bytes().expect("record encodes");
        let decoded = AofRecord::from_bytes(&bytes).expect("record decodes");
        assert_eq!(&decoded, record);

        // Every strict prefix must fail cleanly.
        for cut in 0..bytes.len() {
            assert!(
                AofRecord::from_bytes(&bytes[..cut]).is_err(),
                "truncated AofRecord ({cut}/{}) unexpectedly decoded for {record:?}",
                bytes.len()
            );
        }

        // Trailing bytes must be rejected.
        let mut with_tail = bytes.clone();
        with_tail.push(0x00);
        assert!(AofRecord::from_bytes(&with_tail).is_err());

        encoded_corpus.push(bytes);
    }

    // Crafted OOM-attempt / semantic-violation payloads.
    let adversarial: Vec<Vec<u8>> = vec![
        // Empty
        vec![],
        // Unknown tag
        vec![255, 0, 0, 0, 0],
        // TAG_SET with huge key length (0xFFFF_FFFF)
        vec![1, 0xff, 0xff, 0xff, 0xff],
        // TAG_SET with 512 MiB declared key length but 0 payload bytes
        vec![1, 0x00, 0x00, 0x00, 0x20],
        // TAG_LPUSH with valid key "k" and huge list count (0xFFFF_FFFF)
        vec![4, 1, 0, 0, 0, b'k', 0xff, 0xff, 0xff, 0xff],
        // TAG_ZADD with NaN score
        [
            &[8, 1, 0, 0, 0, b'z', 1, 0, 0, 0][..],
            &f64::NAN.to_le_bytes(),
            &[1, 0, 0, 0, b'm'],
        ]
        .concat(),
        // TAG_EXPIRE with negative seconds
        [&[3, 1, 0, 0, 0, b'k'][..], &(-1i64).to_le_bytes()].concat(),
        // TAG_SETBIT with invalid bit value (2)
        [&[33, 1, 0, 0, 0, b'k'][..], &0i64.to_le_bytes(), &[2]].concat(),
        // TAG_BITOP with invalid op byte (9)
        vec![34, 9, 1, 0, 0, 0, b'd', 0, 0, 0, 0],
        // Invalid UTF-8 key
        vec![2, 2, 0, 0, 0, 0xff, 0xfe],
        // TAG_PFSETREGISTERS with wrong lengths (0, 10, huge)
        vec![42, 1, 0, 0, 0, b'h', 0, 0, 0, 0],
        vec![
            42, 1, 0, 0, 0, b'h', 10, 0, 0, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10,
        ],
        vec![42, 1, 0, 0, 0, b'h', 0xff, 0xff, 0xff, 0xff],
        // TAG_PFADD with huge element count
        vec![41, 1, 0, 0, 0, b'h', 0xff, 0xff, 0xff, 0xff],
    ];
    for payload in &adversarial {
        assert!(
            AofRecord::from_bytes(payload).is_err(),
            "adversarial AOF payload unexpectedly decoded: {payload:?}"
        );
    }

    // 3,000 mutated corpus records + random bytes.
    for i in 0..3_000 {
        let candidate = if i % 3 == 0 {
            rng.random_bytes(128)
        } else {
            let base = &encoded_corpus[i % encoded_corpus.len()];
            rng.mutate(base)
        };
        if let Ok(rec) = AofRecord::from_bytes(&candidate) {
            let re = rec.to_bytes().expect("decoded record must re-encode");
            assert_eq!(AofRecord::from_bytes(&re).unwrap(), rec);
        }
    }
}

#[test]
fn fuzz_aof_file_plaintext_truncation_and_corruption() {
    let mut rng = XorShift64::new(0xA0F1_0002);
    let dir = tempfile::tempdir().expect("tempdir");
    let orig_path = dir.path().join("orig.aof");
    let scratch_path = dir.path().join("scratch.aof");

    let expected = compact_aof_records();
    {
        let mut writer = AofWriter::open(&orig_path).expect("create plaintext AOF");
        for rec in &expected {
            writer.write_record(rec).expect("queue record");
        }
        writer.sync().expect("sync AOF");
    }
    let raw = fs::read(&orig_path).expect("read AOF bytes");
    assert!(raw.len() > 16);

    // Exhaustive truncation: header cuts (< 6B) must error on open; post-header
    // cuts must cleanly return a prefix of `expected` with torn-tail `Ok(None)`.
    for cut in 0..=raw.len() {
        fs::write(&scratch_path, &raw[..cut]).expect("write truncated AOF");
        if cut < 6 {
            assert!(
                AofReader::open(&scratch_path).is_err(),
                "truncated header ({cut}B) should fail open"
            );
        } else {
            let mut reader = AofReader::open(&scratch_path).expect("open with intact header");
            let recovered = read_all_aof(&mut reader).expect("torn tail should stop cleanly");
            assert!(reader.valid_len() <= cut as u64);
            assert!(recovered.len() <= expected.len());
            assert_eq!(&recovered[..], &expected[..recovered.len()]);
            if cut == raw.len() {
                assert_eq!(recovered, expected);
                assert_eq!(reader.valid_len(), raw.len() as u64);
            }
        }
    }

    // Every single-byte corruption anywhere in the AOF file must be detected
    // as an error (never silently accepted with corrupted data).
    for offset in 0..raw.len() {
        let mut corrupted = raw.clone();
        corrupted[offset] ^= 0x01;
        fs::write(&scratch_path, &corrupted).expect("write corrupted AOF");
        let outcome = AofReader::open(&scratch_path).and_then(|mut r| read_all_aof(&mut r));
        assert!(
            outcome.is_err(),
            "single-bit flip at AOF byte {offset}/{} was not rejected",
            raw.len()
        );
    }

    // OOM-attempt frame header: valid plaintext header + frame declaring 500 MiB
    // length (with valid inverted length!) but zero body bytes.
    let mut oom_frame = b"EAOF\x06\x00".to_vec();
    let huge_len: u32 = 500 * 1024 * 1024;
    oom_frame.extend_from_slice(&huge_len.to_le_bytes());
    oom_frame.extend_from_slice(&(!huge_len).to_le_bytes());
    fs::write(&scratch_path, &oom_frame).expect("write oom AOF");
    let mut reader = AofReader::open(&scratch_path).expect("header valid");
    assert!(
        reader.read_record().expect("torn huge frame").is_none(),
        "truncated huge frame must be treated as torn without OOM"
    );

    // 250 random / mutated AOF files.
    for i in 0..250 {
        let bytes = if i % 2 == 0 {
            rng.mutate(&raw)
        } else {
            rng.random_bytes(256)
        };
        fs::write(&scratch_path, &bytes).expect("write fuzz AOF");
        if let Ok(mut reader) = AofReader::open(&scratch_path) {
            while let Ok(Some(_)) = reader.read_record() {
                assert!(reader.valid_len() <= bytes.len() as u64);
            }
            assert!(reader.valid_len() <= bytes.len() as u64);
        }
    }
}

#[cfg(feature = "encryption")]
#[test]
fn fuzz_aof_file_encrypted_v6_and_v7_truncation_and_tampering() {
    let mut rng = XorShift64::new(0xA0F1_0003);
    let dir = tempfile::tempdir().expect("tempdir");
    let key = EncryptionKey::from_bytes([0x5A; 32]);
    let wrong_key = EncryptionKey::from_bytes([0xA5; 32]);
    let expected = compact_aof_records();

    for (label, shard_id, header_len) in [("v6", None, 22usize), ("v7", Some(3u16), 24usize)] {
        let orig_path = dir.path().join(format!("orig_{label}.aof"));
        let scratch_path = dir.path().join(format!("scratch_{label}.aof"));

        {
            let mut writer = match shard_id {
                Some(sid) => AofWriter::open_encrypted_for_shard(&orig_path, key.clone(), sid),
                None => AofWriter::open_encrypted(&orig_path, key.clone()),
            }
            .expect("create encrypted AOF");
            for rec in &expected {
                writer.write_record(rec).expect("queue encrypted record");
            }
            writer.sync().expect("sync encrypted AOF");
        }
        let raw = fs::read(&orig_path).expect("read encrypted AOF");

        // Opening without key must fail with EncryptionRequired.
        assert!(matches!(
            AofReader::open(&orig_path),
            Err(FormatError::EncryptionRequired)
        ));

        // Wrong key must fail decryption.
        let wrong_res = AofReader::open_encrypted(&orig_path, &wrong_key)
            .and_then(|mut r| read_all_aof(&mut r));
        assert!(matches!(wrong_res, Err(FormatError::DecryptionFailed)));

        // Wrong shard ID must fail on v7 shard-bound AOF.
        if let Some(sid) = shard_id {
            assert!(AofReader::open_encrypted_for_shard(&orig_path, &key, sid + 1).is_err());
        }

        // Exhaustive truncation: clean torn-tail prefix recovery.
        for cut in 0..=raw.len() {
            fs::write(&scratch_path, &raw[..cut]).expect("write truncated encrypted AOF");
            let open_res = match shard_id {
                Some(sid) => AofReader::open_encrypted_for_shard(&scratch_path, &key, sid),
                None => AofReader::open_encrypted(&scratch_path, &key),
            };
            if cut < header_len {
                assert!(
                    open_res.is_err(),
                    "{label}: truncated header ({cut}B) must fail open"
                );
            } else {
                let mut reader = open_res.expect("intact encrypted header opens");
                let recovered = read_all_aof(&mut reader).expect("torn tail handled cleanly");
                assert!(reader.valid_len() <= cut as u64);
                assert_eq!(&recovered[..], &expected[..recovered.len()]);
                if cut == raw.len() {
                    assert_eq!(recovered, expected);
                }
            }
        }

        // Every single-bit flip anywhere in header, salt, shard_id, frame header,
        // nonce, ciphertext, AEAD tag, or CRC must be caught.
        for offset in 0..raw.len() {
            let mut tampered = raw.clone();
            tampered[offset] ^= 0x80;
            fs::write(&scratch_path, &tampered).expect("write tampered encrypted AOF");
            let outcome = match shard_id {
                Some(sid) => AofReader::open_encrypted_for_shard(&scratch_path, &key, sid),
                None => AofReader::open_encrypted(&scratch_path, &key),
            }
            .and_then(|mut r| read_all_aof(&mut r));
            assert!(
                outcome.is_err(),
                "{label}: single-bit flip at offset {offset}/{} was not caught",
                raw.len()
            );
        }

        // 150 random / mutated encrypted files.
        for i in 0..150 {
            let bytes = if i % 2 == 0 {
                rng.mutate(&raw)
            } else {
                rng.random_bytes(256)
            };
            fs::write(&scratch_path, &bytes).expect("write fuzz encrypted AOF");
            let open_res = match shard_id {
                Some(sid) => AofReader::open_encrypted_for_shard(&scratch_path, &key, sid),
                None => AofReader::open_encrypted(&scratch_path, &key),
            };
            if let Ok(mut reader) = open_res {
                while let Ok(Some(_)) = reader.read_record() {
                    assert!(reader.valid_len() <= bytes.len() as u64);
                }
            }
        }
    }
}

#[test]
fn fuzz_snapshot_value_and_bytes_plaintext() {
    let mut rng = XorShift64::new(0x5A49_0001);
    let entries = full_snap_entries();

    // 1. Standalone SnapValue round-trip, truncation, trailing bytes, and mutations.
    let mut encoded_values = Vec::with_capacity(entries.len());
    for entry in &entries {
        let bytes = serialize_snap_value(&entry.value).expect("serialize SnapValue");
        let decoded = deserialize_snap_value(&bytes).expect("deserialize SnapValue");
        assert_eq!(decoded, entry.value);

        for cut in 0..bytes.len() {
            assert!(deserialize_snap_value(&bytes[..cut]).is_err());
        }
        let mut with_tail = bytes.clone();
        with_tail.push(0x42);
        assert!(deserialize_snap_value(&with_tail).is_err());
        encoded_values.push(bytes);
    }

    // Crafted OOM-attempt / NaN SnapValue payloads.
    let bad_values: Vec<Vec<u8>> = vec![
        vec![],
        vec![99],
        vec![0, 0xff, 0xff, 0xff, 0xff],
        vec![1, 0xff, 0xff, 0xff, 0xff],
        vec![3, 0xff, 0xff, 0xff, 0xff],
        [
            &[2, 1, 0, 0, 0][..],
            &f64::NAN.to_le_bytes(),
            &[1, 0, 0, 0, b'a'],
        ]
        .concat(),
        // TYPE_HYPERLOGLOG with invalid register lengths (0, 4, huge OOM attempt)
        vec![7, 0, 0, 0, 0],
        vec![7, 4, 0, 0, 0, 1, 2, 3, 4],
        vec![7, 0xff, 0xff, 0xff, 0xff],
    ];
    for payload in &bad_values {
        assert!(deserialize_snap_value(payload).is_err());
    }

    for i in 0..2_500 {
        let candidate = if i % 3 == 0 {
            rng.random_bytes(128)
        } else {
            rng.mutate(&encoded_values[i % encoded_values.len()])
        };
        if let Ok(val) = deserialize_snap_value(&candidate) {
            let re = serialize_snap_value(&val).expect("re-encode SnapValue");
            assert_eq!(deserialize_snap_value(&re).unwrap(), val);
        }
    }

    // 2. Full in-memory snapshot byte stream (`read_snapshot_from_bytes`).
    let snap_bytes = write_snapshot_bytes(5, &entries).expect("write snapshot bytes");
    let (shard_id, decoded_entries) =
        read_snapshot_from_bytes(&snap_bytes).expect("read snapshot bytes");
    assert_eq!(shard_id, 5);
    assert_eq!(decoded_entries, entries);

    // Every strict prefix of a snapshot must be rejected (snapshots are atomic).
    for cut in 0..snap_bytes.len() {
        assert!(
            read_snapshot_from_bytes(&snap_bytes[..cut]).is_err(),
            "truncated snapshot ({cut}/{}) unexpectedly succeeded",
            snap_bytes.len()
        );
    }

    // Every single-byte corruption must be detected.
    for offset in 0..snap_bytes.len() {
        let mut corrupted = snap_bytes.clone();
        corrupted[offset] ^= 0x01;
        assert!(
            read_snapshot_from_bytes(&corrupted).is_err(),
            "single-bit flip at snapshot byte {offset}/{} was not rejected",
            snap_bytes.len()
        );
    }

    // OOM-attempt frame length in snapshot stream.
    let mut oom_snap = b"ESNP\x06\x00\x00\x00".to_vec();
    let huge_len: u32 = 500 * 1024 * 1024;
    oom_snap.extend_from_slice(&huge_len.to_le_bytes());
    oom_snap.extend_from_slice(&(!huge_len).to_le_bytes());
    assert!(read_snapshot_from_bytes(&oom_snap).is_err());

    for i in 0..1_500 {
        let candidate = if i % 2 == 0 {
            rng.mutate(&snap_bytes)
        } else {
            rng.random_bytes(256)
        };
        if let Ok((sid, ents)) = read_snapshot_from_bytes(&candidate) {
            let re = write_snapshot_bytes(sid, &ents).expect("re-encode snapshot");
            let (re_sid, re_ents) = read_snapshot_from_bytes(&re).expect("re-read snapshot");
            assert_eq!(re_sid, sid);
            assert_eq!(re_ents, ents);
        }
    }

    // 3. On-disk `SnapshotWriter` / `SnapshotReader` plaintext check + mutations.
    let dir = tempfile::tempdir().expect("tempdir");
    let orig_path = dir.path().join("orig.snap");
    let scratch_path = dir.path().join("scratch.snap");
    let compact = compact_snap_entries();

    let snap_id = {
        let mut writer = SnapshotWriter::create(&orig_path, 2).expect("create snapshot");
        for entry in &compact {
            writer.write_entry(entry).expect("write entry");
        }
        writer.finish().expect("finish snapshot")
    };
    let (got_shard, got_entries, got_id) =
        read_all_snap_plaintext(&orig_path).expect("read plaintext snapshot");
    assert_eq!(got_shard, 2);
    assert_eq!(got_entries, compact);
    assert_eq!(got_id, snap_id);

    let file_bytes = fs::read(&orig_path).expect("read snapshot file");
    for i in 0..150 {
        let candidate = if i % 2 == 0 {
            rng.mutate(&file_bytes)
        } else {
            rng.random_bytes(256)
        };
        fs::write(&scratch_path, &candidate).expect("write fuzz snapshot");
        let _ = read_all_snap_plaintext(&scratch_path);
    }
}

#[cfg(feature = "encryption")]
#[test]
fn fuzz_snapshot_file_encrypted_tampering_and_truncation() {
    let mut rng = XorShift64::new(0x5A49_0002);
    let dir = tempfile::tempdir().expect("tempdir");
    let orig_path = dir.path().join("enc.snap");
    let scratch_path = dir.path().join("enc_scratch.snap");
    let key = EncryptionKey::from_bytes([0x3C; 32]);
    let wrong_key = EncryptionKey::from_bytes([0xC3; 32]);
    let entries = compact_snap_entries();

    let snap_id = {
        let mut writer =
            SnapshotWriter::create_encrypted(&orig_path, 4, &key).expect("create encrypted snap");
        for entry in &entries {
            writer.write_entry(entry).expect("write encrypted entry");
        }
        writer.finish().expect("finish encrypted snap")
    };

    let (got_shard, got_entries, got_id) =
        read_all_snap_encrypted(&orig_path, &key).expect("read encrypted snap");
    assert_eq!(got_shard, 4);
    assert_eq!(got_entries, entries);
    assert_eq!(got_id, snap_id);

    // Plaintext reader must refuse encrypted snapshot; wrong key must fail AEAD.
    assert!(matches!(
        SnapshotReader::open(&orig_path),
        Err(FormatError::EncryptionRequired)
    ));
    assert!(matches!(
        read_all_snap_encrypted(&orig_path, &wrong_key),
        Err(FormatError::DecryptionFailed)
    ));

    let raw = fs::read(&orig_path).expect("read encrypted snap bytes");

    // Every strict prefix truncation must fail.
    for cut in 0..raw.len() {
        fs::write(&scratch_path, &raw[..cut]).expect("write truncated encrypted snap");
        assert!(
            read_all_snap_encrypted(&scratch_path, &key).is_err(),
            "truncated encrypted snapshot ({cut}/{}) unexpectedly succeeded",
            raw.len()
        );
    }

    // Every single-bit flip anywhere in header, salt, shard_id, entries,
    // sentinel frame, or encrypted trailer must fail.
    for offset in 0..raw.len() {
        let mut tampered = raw.clone();
        tampered[offset] ^= 0x40;
        fs::write(&scratch_path, &tampered).expect("write tampered encrypted snap");
        assert!(
            read_all_snap_encrypted(&scratch_path, &key).is_err(),
            "single-bit flip at encrypted snapshot offset {offset}/{} was not caught",
            raw.len()
        );
    }

    // 150 random / mutated encrypted snapshot files.
    for i in 0..150 {
        let bytes = if i % 2 == 0 {
            rng.mutate(&raw)
        } else {
            rng.random_bytes(256)
        };
        fs::write(&scratch_path, &bytes).expect("write fuzz encrypted snap");
        let _ = read_all_snap_encrypted(&scratch_path, &key);
    }
}
