//! Integration tests for HyperLogLog commands: `PFADD`, `PFCOUNT`, `PFMERGE`,
//! keyspace introspection, ACL category enforcement, cross-shard operations,
//! and persistence recovery across server restart.

use std::time::{Duration, Instant};

use ember_protocol::Frame;

use crate::helpers::{ServerOptions, TestClient, TestServer};

/// Mirrors `ember_core::engine::shard_index` so cross-shard tests can
/// deterministically pick keys that map to distinct shards.
fn shard_for_key(key: &str, shard_count: usize) -> usize {
    const FNV_OFFSET: u64 = 0xcbf29ce484222325;
    const FNV_PRIME: u64 = 0x100000001b3;

    let mut hash = FNV_OFFSET;
    for &byte in ember_protocol::slots::extract_hash_tag(key.as_bytes()) {
        hash ^= byte as u64;
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    if shard_count.is_power_of_two() {
        (hash as usize) & (shard_count - 1)
    } else {
        (hash % shard_count as u64) as usize
    }
}

/// Finds one key name per shard `0..shard_count` with the given prefix.
fn keys_across_shards(prefix: &str, shard_count: usize) -> Vec<String> {
    let mut found: Vec<Option<String>> = vec![None; shard_count];
    let mut i = 0usize;
    while found.iter().any(Option::is_none) {
        let candidate = format!("{prefix}:{i}");
        let shard = shard_for_key(&candidate, shard_count);
        if found[shard].is_none() {
            found[shard] = Some(candidate);
        }
        i += 1;
    }
    found.into_iter().map(Option::unwrap).collect()
}

/// Polls `INFO persistence` until `rdb_bgsave_in_progress:0` is observed.
async fn wait_bgsave_done(c: &mut TestClient) {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let info = c
            .get_bulk(&["INFO", "persistence"])
            .await
            .expect("INFO persistence must return bulk");
        if info
            .lines()
            .any(|l| l.trim_end_matches('\r') == "rdb_bgsave_in_progress:0")
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for BGSAVE completion; INFO persistence:\n{info}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

// --- PFADD ---

#[tokio::test]
async fn pfadd_zero_one_many_and_duplicates() {
    let server = TestServer::start();
    let mut c = server.connect().await;

    // 0 elements creates an empty HLL and returns 1; second call returns 0.
    assert_eq!(c.get_int(&["PFADD", "empty"]).await, 1);
    assert_eq!(c.get_int(&["EXISTS", "empty"]).await, 1);
    assert_eq!(c.get_int(&["PFCOUNT", "empty"]).await, 0);
    assert_eq!(c.get_int(&["PFADD", "empty"]).await, 0);

    // 1 element and duplicate check.
    assert_eq!(c.get_int(&["PFADD", "h1", "alpha"]).await, 1);
    assert_eq!(c.get_int(&["PFADD", "h1", "alpha"]).await, 0);
    assert_eq!(c.get_int(&["PFCOUNT", "h1"]).await, 1);

    // Multiple elements, including duplicates and binary-safe payloads.
    assert_eq!(
        c.get_int(&["PFADD", "h1", "beta", "gamma", "beta"]).await,
        1
    );
    assert_eq!(c.get_int(&["PFADD", "h1", "alpha", "gamma"]).await, 0);
    assert_eq!(c.get_int(&["PFCOUNT", "h1"]).await, 3);

    // Binary-safe elements (embedded NUL + high bytes).
    match c
        .cmd_raw(&[b"PFADD", b"h1", b"\x00\x01\xff", b"\x00\x02\xfe"])
        .await
    {
        Frame::Integer(n) => assert_eq!(n, 1),
        other => panic!("expected Integer(1), got {other:?}"),
    }
    assert_eq!(c.get_int(&["PFCOUNT", "h1"]).await, 5);
}

#[tokio::test]
async fn pfadd_wrongtype_rejected() {
    let server = TestServer::start();
    let mut c = server.connect().await;

    c.ok(&["SET", "str", "hello"]).await;
    c.get_int(&["LPUSH", "lst", "a"]).await;
    c.get_int(&["SADD", "set", "a"]).await;
    c.get_int(&["HSET", "hsh", "f", "v"]).await;
    c.get_int(&["ZADD", "zst", "1", "m"]).await;

    for key in ["str", "lst", "set", "hsh", "zst"] {
        let err = c.err(&["PFADD", key, "x"]).await;
        assert!(
            err.contains("WRONGTYPE"),
            "expected WRONGTYPE for {key}, got {err}"
        );
        let err0 = c.err(&["PFADD", key]).await;
        assert!(
            err0.contains("WRONGTYPE"),
            "expected WRONGTYPE for 0-arg PFADD on {key}, got {err0}"
        );
    }
}

// --- PFCOUNT ---

#[tokio::test]
async fn pfcount_single_multi_cross_shard_missing_and_wrongtype() {
    let server = TestServer::start_with(ServerOptions {
        shards: Some(4),
        ..Default::default()
    });
    let mut c = server.connect().await;

    // Missing keys return 0 (single and multi).
    assert_eq!(c.get_int(&["PFCOUNT", "nope"]).await, 0);
    assert_eq!(c.get_int(&["PFCOUNT", "nope1", "nope2"]).await, 0);

    // Pick 4 keys guaranteed to live on 4 distinct shards.
    let keys = keys_across_shards("hll_cnt", 4);
    assert_eq!(shard_for_key(&keys[0], 4), 0);
    assert_eq!(shard_for_key(&keys[1], 4), 1);
    assert_eq!(shard_for_key(&keys[2], 4), 2);
    assert_eq!(shard_for_key(&keys[3], 4), 3);

    // Add overlapping ranges across all 4 shards:
    // shard 0: 0..300, shard 1: 200..500, shard 2: 400..700, shard 3: 600..1000
    // Union cardinality = 1,000 distinct elements.
    let ranges = [(0usize, 300), (200, 500), (400, 700), (600, 1_000)];
    for (key, (start, end)) in keys.iter().zip(ranges) {
        let mut args: Vec<String> = Vec::with_capacity(2 + (end - start));
        args.push("PFADD".into());
        args.push(key.clone());
        for i in start..end {
            args.push(format!("user:{i}"));
        }
        let refs: Vec<&str> = args.iter().map(String::as_str).collect();
        assert_eq!(c.get_int(&refs).await, 1);
    }

    // Single-key fast path accuracy check.
    let c0 = c.get_int(&["PFCOUNT", &keys[0]]).await;
    assert!((285..=315).contains(&c0), "expected ~300, got {c0}");

    // Cross-shard multi-key PFCOUNT (plus a missing key).
    let combined = c
        .get_int(&[
            "PFCOUNT",
            &keys[0],
            &keys[1],
            "missing_hll",
            &keys[2],
            &keys[3],
        ])
        .await;
    assert!(
        (960..=1_040).contains(&combined),
        "expected ~1000 across 4 shards, got {combined}"
    );

    // Same-shard multi-key PFCOUNT using hash tags.
    assert_eq!(c.get_int(&["PFADD", "{same}:a", "x", "y"]).await, 1);
    assert_eq!(c.get_int(&["PFADD", "{same}:b", "y", "z"]).await, 1);
    assert_eq!(c.get_int(&["PFCOUNT", "{same}:a", "{same}:b"]).await, 3);

    // WRONGTYPE on single-key and multi-key (cross-shard).
    c.ok(&["SET", "not_hll", "str"]).await;
    assert!(c.err(&["PFCOUNT", "not_hll"]).await.contains("WRONGTYPE"));
    assert!(c
        .err(&["PFCOUNT", &keys[0], "not_hll", &keys[1]])
        .await
        .contains("WRONGTYPE"));
}

// --- PFMERGE ---

#[tokio::test]
async fn pfmerge_same_shard_cross_shard_existing_dest_and_errors() {
    let server = TestServer::start_with(ServerOptions {
        shards: Some(4),
        ..Default::default()
    });
    let mut c = server.connect().await;

    // 0-source PFMERGE creates an empty HLL when dest is missing.
    c.ok(&["PFMERGE", "empty_merged"]).await;
    assert_eq!(c.get_int(&["EXISTS", "empty_merged"]).await, 1);
    assert_eq!(c.get_int(&["PFCOUNT", "empty_merged"]).await, 0);

    // PFMERGE with only missing sources creates an empty HLL.
    c.ok(&["PFMERGE", "from_missing", "m1", "m2"]).await;
    assert_eq!(c.get_int(&["EXISTS", "from_missing"]).await, 1);
    assert_eq!(c.get_int(&["PFCOUNT", "from_missing"]).await, 0);

    // Same-shard PFMERGE preserving existing dest elements and TTL.
    c.get_int(&["PFADD", "{m}:dst", "a", "b"]).await;
    c.get_int(&["EXPIRE", "{m}:dst", "300"]).await;
    c.get_int(&["PFADD", "{m}:s1", "b", "c"]).await;
    c.get_int(&["PFADD", "{m}:s2", "d"]).await;
    c.ok(&["PFMERGE", "{m}:dst", "{m}:s1", "{m}:s2"]).await;
    assert_eq!(c.get_int(&["PFCOUNT", "{m}:dst"]).await, 4);
    let ttl = c.get_int(&["TTL", "{m}:dst"]).await;
    assert!(ttl > 0 && ttl <= 300, "dest TTL should be preserved: {ttl}");

    // Cross-shard PFMERGE across 4 distinct shards, including existing dest with TTL.
    let keys = keys_across_shards("hll_mrg", 4);
    let dest = &keys[0];
    let s1 = &keys[1];
    let s2 = &keys[2];
    let s3 = &keys[3];

    c.get_int(&["PFADD", dest, "d0", "d1"]).await;
    c.get_int(&["EXPIRE", dest, "300"]).await;
    c.get_int(&["PFADD", s1, "s1_a", "s1_b", "d1"]).await;
    c.get_int(&["PFADD", s2, "s2_a", "s2_b"]).await;
    // Leave s3 missing to verify missing cross-shard sources work.

    c.ok(&["PFMERGE", dest, s1, s2, s3]).await;
    assert_eq!(c.get_int(&["PFCOUNT", dest]).await, 6);
    let ttl = c.get_int(&["TTL", dest]).await;
    assert!(
        ttl > 0 && ttl <= 300,
        "cross-shard dest TTL should be preserved: {ttl}"
    );

    // WRONGTYPE on dest or any source must fail and leave dest untouched.
    c.ok(&["SET", "bad_str", "nope"]).await;
    assert!(c
        .err(&["PFMERGE", "bad_str", s1])
        .await
        .contains("WRONGTYPE"));
    assert_eq!(
        c.get_bulk(&["GET", "bad_str"]).await.as_deref(),
        Some("nope")
    );

    assert!(c
        .err(&["PFMERGE", "untouched_dest", s1, "bad_str"])
        .await
        .contains("WRONGTYPE"));
    assert_eq!(c.get_int(&["EXISTS", "untouched_dest"]).await, 0);
}

// --- Keyspace introspection, encoding promotion, and ACL ---

#[tokio::test]
async fn hyperloglog_type_encoding_memory_del_expire_and_acl() {
    let server = TestServer::start();
    let mut c = server.connect().await;

    // Small HLL starts in sparse encoding.
    c.get_int(&["PFADD", "h", "one", "two"]).await;
    match c.cmd(&["TYPE", "h"]).await {
        Frame::Simple(t) => assert_eq!(t, "hyperloglog"),
        other => panic!("expected Simple(hyperloglog), got {other:?}"),
    }
    assert_eq!(
        c.get_bulk(&["OBJECT", "ENCODING", "h"]).await.as_deref(),
        Some("sparse")
    );
    let mem_sparse = c.get_int(&["MEMORY", "USAGE", "h"]).await;
    assert!(mem_sparse > 0 && mem_sparse < 12_288);

    // Adding >1,024 distinct elements promotes to dense encoding (~12 KiB).
    let mut batch: Vec<String> = Vec::with_capacity(2_002);
    batch.push("PFADD".into());
    batch.push("h".into());
    for i in 0..2_000 {
        batch.push(format!("elem:{i}"));
    }
    let refs: Vec<&str> = batch.iter().map(String::as_str).collect();
    assert_eq!(c.get_int(&refs).await, 1);

    assert_eq!(
        c.get_bulk(&["OBJECT", "ENCODING", "h"]).await.as_deref(),
        Some("dense")
    );
    let mem_dense = c.get_int(&["MEMORY", "USAGE", "h"]).await;
    assert!(
        mem_dense >= 12_288,
        "dense HLL memory usage should be >= 12288, got {mem_dense}"
    );
    let est = c.get_int(&["PFCOUNT", "h"]).await;
    assert!((1_920..=2_080).contains(&est), "expected ~2002, got {est}");

    // EXPIRE & DEL work normally on HyperLogLog keys.
    assert_eq!(c.get_int(&["EXPIRE", "h", "60"]).await, 1);
    assert!(c.get_int(&["TTL", "h"]).await > 0);
    assert_eq!(c.get_int(&["DEL", "h"]).await, 1);
    assert_eq!(c.get_int(&["EXISTS", "h"]).await, 0);
    assert_eq!(c.get_int(&["PFCOUNT", "h"]).await, 0);

    // ACL CAT hyperloglog includes pfadd, pfcount, pfmerge.
    match c.cmd(&["ACL", "CAT", "hyperloglog"]).await {
        Frame::Array(items) => {
            let names: Vec<String> = items
                .into_iter()
                .map(|f| match f {
                    Frame::Bulk(b) => String::from_utf8_lossy(&b).to_string(),
                    other => panic!("unexpected ACL CAT item {other:?}"),
                })
                .collect();
            assert!(names.contains(&"pfadd".to_string()));
            assert!(names.contains(&"pfcount".to_string()));
            assert!(names.contains(&"pfmerge".to_string()));
        }
        other => panic!("expected Array from ACL CAT hyperloglog, got {other:?}"),
    }
}

// --- Persistence recovery (AOF + BGSAVE + cross-shard PFMERGE across restart) ---

#[tokio::test]
async fn hyperloglog_and_cross_shard_pfmerge_survive_restart() {
    let dir = tempfile::tempdir().unwrap();
    let shards = 4;
    let keys = keys_across_shards("persist_hll", shards);
    let dest = &keys[0];
    let src1 = &keys[1];
    let src2 = &keys[2];
    let dense_key = &keys[3];

    let expected_merged;
    let expected_dense;

    {
        let server = TestServer::start_with(ServerOptions {
            appendonly: true,
            appendfsync: Some("always"),
            data_dir_path: Some(dir.path().to_path_buf()),
            shards: Some(shards),
            ..Default::default()
        });
        let mut c = server.connect().await;

        // 1. Seed a dense HLL before BGSAVE so snapshot TYPE_HYPERLOGLOG is exercised.
        let mut batch: Vec<String> = Vec::with_capacity(2_002);
        batch.push("PFADD".into());
        batch.push(dense_key.clone());
        for i in 0..2_000 {
            batch.push(format!("snap:{i}"));
        }
        let refs: Vec<&str> = batch.iter().map(String::as_str).collect();
        c.get_int(&refs).await;
        expected_dense = c.get_int(&["PFCOUNT", dense_key]).await;

        // 2. Seed a sparse HLL before BGSAVE.
        c.get_int(&["PFADD", src1, "a", "b", "c"]).await;

        // Trigger BGSAVE and wait for completion.
        let reply = c.cmd(&["BGSAVE"]).await;
        assert!(
            matches!(reply, Frame::Simple(_)),
            "expected Simple from BGSAVE, got {reply:?}"
        );
        wait_bgsave_done(&mut c).await;

        // 3. Post-snapshot AOF mutations: PFADD + cross-shard PFMERGE + DEL sources!
        // Deleting src1 and src2 proves recovery relies on dest's PfSetRegisters record,
        // NOT on re-executing PFMERGE against source keys on other shards.
        c.get_int(&["PFADD", src2, "c", "d", "e", "f"]).await;
        c.get_int(&["PFADD", dest, "initial"]).await;
        c.ok(&["PFMERGE", dest, src1, src2]).await;
        expected_merged = c.get_int(&["PFCOUNT", dest]).await;
        assert_eq!(expected_merged, 7);

        c.get_int(&["DEL", src1, src2]).await;

        // Also create an empty HLL via 0-element PFADD after snapshot.
        assert_eq!(c.get_int(&["PFADD", "empty_after_snap"]).await, 1);
    }

    // Restart server against the same data directory.
    {
        let server = TestServer::start_with(ServerOptions {
            appendonly: true,
            appendfsync: Some("always"),
            data_dir_path: Some(dir.path().to_path_buf()),
            shards: Some(shards),
            ..Default::default()
        });
        let mut c = server.connect().await;

        // Snapshot dense HLL recovered identically.
        assert_eq!(c.get_int(&["PFCOUNT", dense_key]).await, expected_dense);
        assert_eq!(
            c.get_bulk(&["OBJECT", "ENCODING", dense_key])
                .await
                .as_deref(),
            Some("dense")
        );

        // Cross-shard PFMERGE result survived restart even though sources were deleted!
        assert_eq!(c.get_int(&["PFCOUNT", dest]).await, expected_merged);
        assert_eq!(
            c.get_bulk(&["OBJECT", "ENCODING", dest]).await.as_deref(),
            Some("sparse")
        );
        assert_eq!(c.get_int(&["EXISTS", src1]).await, 0);
        assert_eq!(c.get_int(&["EXISTS", src2]).await, 0);

        // 0-element PFADD empty HLL survived restart.
        assert_eq!(c.get_int(&["EXISTS", "empty_after_snap"]).await, 1);
        assert_eq!(c.get_int(&["PFCOUNT", "empty_after_snap"]).await, 0);
    }
}
