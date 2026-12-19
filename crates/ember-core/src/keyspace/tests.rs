use std::thread;
use std::time::Duration;

use bytes::Bytes;

use crate::types::sorted_set::ZAddFlags;
use crate::types::{InsertPosition, ListSide};

use super::*;

#[test]
fn del_existing() {
    let mut ks = Keyspace::new();
    ks.set("key".into(), Bytes::from("val"), None, SetCondition::Always);
    assert!(ks.del("key"));
    assert_eq!(ks.get("key").unwrap(), None);
}

#[test]
fn del_missing() {
    let mut ks = Keyspace::new();
    assert!(!ks.del("nope"));
}

#[test]
fn exists_present_and_absent() {
    let mut ks = Keyspace::new();
    ks.set(
        "yes".into(),
        Bytes::from("here"),
        None,
        SetCondition::Always,
    );
    assert!(ks.exists("yes"));
    assert!(!ks.exists("no"));
}

#[test]
fn ttl_no_expiry() {
    let mut ks = Keyspace::new();
    ks.set("key".into(), Bytes::from("val"), None, SetCondition::Always);
    assert_eq!(ks.ttl("key"), TtlResult::NoExpiry);
}

#[test]
fn ttl_not_found() {
    let mut ks = Keyspace::new();
    assert_eq!(ks.ttl("missing"), TtlResult::NotFound);
}

#[test]
fn ttl_with_expiry() {
    let mut ks = Keyspace::new();
    ks.set(
        "key".into(),
        Bytes::from("val"),
        Some(Duration::from_secs(100)),
        SetCondition::Always,
    );
    match ks.ttl("key") {
        TtlResult::Seconds(s) => assert!((98..=100).contains(&s)),
        other => panic!("expected Seconds, got {other:?}"),
    }
}

#[test]
fn ttl_expired_key() {
    let mut ks = Keyspace::new();
    ks.set(
        "temp".into(),
        Bytes::from("val"),
        Some(Duration::from_millis(10)),
        SetCondition::Always,
    );
    thread::sleep(Duration::from_millis(30));
    assert_eq!(ks.ttl("temp"), TtlResult::NotFound);
}

#[test]
fn expire_existing_key() {
    let mut ks = Keyspace::new();
    ks.set("key".into(), Bytes::from("val"), None, SetCondition::Always);
    assert!(ks.expire("key", 60));
    match ks.ttl("key") {
        TtlResult::Seconds(s) => assert!((58..=60).contains(&s)),
        other => panic!("expected Seconds, got {other:?}"),
    }
}

#[test]
fn expire_missing_key() {
    let mut ks = Keyspace::new();
    assert!(!ks.expire("nope", 60));
}

#[test]
fn del_expired_key_returns_false() {
    let mut ks = Keyspace::new();
    ks.set(
        "temp".into(),
        Bytes::from("val"),
        Some(Duration::from_millis(10)),
        SetCondition::Always,
    );
    thread::sleep(Duration::from_millis(30));
    // key is expired, del should return false (not found)
    assert!(!ks.del("temp"));
}

// -- memory tracking tests --

#[test]
fn memory_increases_on_set() {
    let mut ks = Keyspace::new();
    assert_eq!(ks.stats().used_bytes, 0);
    ks.set(
        "key".into(),
        Bytes::from("value"),
        None,
        SetCondition::Always,
    );
    assert!(ks.stats().used_bytes > 0);
    assert_eq!(ks.stats().key_count, 1);
}

#[test]
fn memory_decreases_on_del() {
    let mut ks = Keyspace::new();
    ks.set(
        "key".into(),
        Bytes::from("value"),
        None,
        SetCondition::Always,
    );
    let after_set = ks.stats().used_bytes;
    ks.del("key");
    assert_eq!(ks.stats().used_bytes, 0);
    assert!(after_set > 0);
}

#[test]
fn memory_adjusts_on_overwrite() {
    let mut ks = Keyspace::new();
    ks.set(
        "key".into(),
        Bytes::from("short"),
        None,
        SetCondition::Always,
    );
    let small = ks.stats().used_bytes;

    ks.set(
        "key".into(),
        Bytes::from("a much longer value"),
        None,
        SetCondition::Always,
    );
    let large = ks.stats().used_bytes;

    assert!(large > small);
    assert_eq!(ks.stats().key_count, 1);
}

#[test]
fn memory_decreases_on_expired_removal() {
    let mut ks = Keyspace::new();
    ks.set(
        "temp".into(),
        Bytes::from("data"),
        Some(Duration::from_millis(10)),
        SetCondition::Always,
    );
    assert!(ks.stats().used_bytes > 0);
    thread::sleep(Duration::from_millis(30));
    // trigger lazy expiration
    let _ = ks.get("temp");
    assert_eq!(ks.stats().used_bytes, 0);
    assert_eq!(ks.stats().key_count, 0);
}

#[test]
fn stats_tracks_expiry_count() {
    let mut ks = Keyspace::new();
    ks.set("a".into(), Bytes::from("1"), None, SetCondition::Always);
    ks.set(
        "b".into(),
        Bytes::from("2"),
        Some(Duration::from_secs(100)),
        SetCondition::Always,
    );
    ks.set(
        "c".into(),
        Bytes::from("3"),
        Some(Duration::from_secs(200)),
        SetCondition::Always,
    );

    let stats = ks.stats();
    assert_eq!(stats.key_count, 3);
    assert_eq!(stats.keys_with_expiry, 2);
}

// -- eviction tests --

#[test]
fn scan_finishes_in_len_over_count_calls() {
    let mut ks = Keyspace::new();
    for i in 0..100 {
        ks.set(
            format!("k{i}"),
            Bytes::from("v"),
            None,
            SetCondition::Always,
        );
    }
    let (mut cursor, mut calls, mut seen) = (0, 0, 0);
    loop {
        let (next, keys) = ks.scan_keys(cursor, 10, None);
        calls += 1;
        seen += keys.len();
        if next == 0 {
            break;
        }
        cursor = next;
    }
    assert_eq!((calls, seen), (10, 100));
}

#[test]
fn scan_returns_every_key_present_for_the_whole_scan() {
    let mut ks = Keyspace::new();
    for i in 0..200 {
        ks.set(
            format!("k{i}"),
            Bytes::from("v"),
            None,
            SetCondition::Always,
        );
    }
    // even-numbered keys stay; odd ones are deleted while scanning
    let mut found = std::collections::HashSet::new();
    let (mut cursor, mut next_odd) = (0, 1);
    loop {
        let (next, keys) = ks.scan_keys(cursor, 7, None);
        found.extend(keys);
        if next == 0 {
            break;
        }
        cursor = next;
        for _ in 0..3 {
            if next_odd < 200 {
                ks.del(&format!("k{next_odd}"));
                next_odd += 2;
            }
        }
    }
    for i in (0..200).step_by(2) {
        assert!(found.contains(&format!("k{i}")), "k{i} was skipped");
    }
}

/// Size of the small test entry `"a" = "val"`.
const SMALL_ENTRY: usize = 1 + 3 + memory::ENTRY_OVERHEAD;

/// A memory limit that fits one small entry but not two, after the
/// safety margin `memory::effective_limit` takes off.
fn one_entry_limit() -> usize {
    (SMALL_ENTRY + 10) * 100 / memory::MEMORY_SAFETY_MARGIN_PERCENT
}

#[test]
fn restore_within_limit_refuses_what_does_not_fit() {
    let config = ShardConfig {
        max_memory: Some(one_entry_limit()),
        eviction_policy: EvictionPolicy::NoEviction,
        ..ShardConfig::default()
    };
    let mut ks = Keyspace::with_config(config);
    assert!(ks.restore_within_limit("a".into(), Value::String(Bytes::from("val")), None));
    assert!(!ks.restore_within_limit("b".into(), Value::String(Bytes::from("val")), None));
    assert!(!ks.exists("b"));
    // replacing a key only needs room for the difference
    assert!(ks.restore_within_limit("a".into(), Value::String(Bytes::from("new")), None));
}

#[test]
fn noeviction_returns_oom_when_full() {
    let config = ShardConfig {
        max_memory: Some(one_entry_limit()),
        eviction_policy: EvictionPolicy::NoEviction,
        ..ShardConfig::default()
    };
    let mut ks = Keyspace::with_config(config);

    // first key should fit
    assert_eq!(
        ks.set("a".into(), Bytes::from("val"), None, SetCondition::Always),
        SetResult::Ok
    );

    // second key should push us over the limit
    let result = ks.set("b".into(), Bytes::from("val"), None, SetCondition::Always);
    assert_eq!(result, SetResult::OutOfMemory);

    // original key should still be there
    assert!(ks.exists("a"));
}

/// The tracked total must match the sum of the entries' sizes plus expiry
/// tracking overhead.
fn assert_memory_matches(ks: &Keyspace) {
    let total: usize = ks.entries.iter().map(|(k, e)| e.total_size(k)).sum();
    let expiring: usize = ks
        .expiring
        .iter()
        .map(|k| memory::expiry_entry_size(k))
        .sum();
    let entries_only: usize = ks.entries.iter().map(|(k, e)| e.entry_size(k)).sum();
    assert_eq!(total, entries_only + expiring);
    assert_eq!(ks.memory.used_bytes(), total);
    assert_eq!(ks.memory.key_count(), ks.entries.len());
}

#[test]
fn memory_matches_the_entries_after_collection_writes() {
    let mut ks = Keyspace::new();
    let b = |s: &str| Bytes::from(s.to_owned());

    ks.rpush("l", &[b("a"), b("bbb"), b("cc"), b("bbb")])
        .unwrap();
    ks.lpush("l", &[b("dddd")]).unwrap();
    ks.lset("l", 1, b("eeeeee")).unwrap();
    ks.linsert("l", InsertPosition::Before, b"cc", b("f"))
        .unwrap();
    ks.lrem("l", 0, b"bbb").unwrap();
    ks.ltrim("l", 1, -1).unwrap();
    ks.lpop("l").unwrap();
    assert_memory_matches(&ks);

    let members: Vec<String> = (0..50).map(|i| format!("m{i}")).collect();
    ks.sadd("s", &members).unwrap();
    ks.srem("s", &members[..10]).unwrap();
    ks.spop("s", 5).unwrap();
    ks.smove("s", "s2", &members[20]).unwrap();
    assert_memory_matches(&ks);

    // past 32 fields the hash switches to its map form
    let fields: Vec<(String, Bytes)> = (0..40).map(|i| (format!("f{i}"), b("v"))).collect();
    ks.hset("h", &fields[..10]).unwrap();
    assert_memory_matches(&ks);
    ks.hset("h", &fields).unwrap();
    ks.hset("h", &[("f1".into(), b("longer value"))]).unwrap();
    ks.hincrby("h", "n", 5).unwrap();
    ks.hincrbyfloat("h", "x", 1.5).unwrap();
    ks.hdel("h", &["f2".into(), "f3".into()]).unwrap();
    assert_memory_matches(&ks);

    let scored: Vec<(f64, String)> = (0..20).map(|i| (i as f64, format!("z{i}"))).collect();
    ks.zadd("z", &scored, &ZAddFlags::default()).unwrap();
    ks.zincrby("z", 2.0, "new").unwrap();
    ks.zrem("z", &["z1".into()]).unwrap();
    ks.zpopmin("z", 3).unwrap();
    ks.zpopmax("z", 3).unwrap();
    assert_memory_matches(&ks);

    // emptying a collection removes the key
    ks.zpopmin("z", 100).unwrap();
    ks.ltrim("l", 1, 0).unwrap();
    assert!(!ks.exists("z"));
    assert!(!ks.exists("l"));
    assert_memory_matches(&ks);

    // a write that adds nothing to a new key leaves no key behind
    let xx = ZAddFlags {
        xx: true,
        ..ZAddFlags::default()
    };
    ks.zadd("z", &scored, &xx).unwrap();
    assert!(!ks.exists("z"));
    assert!(ks.hincrby("h2", "f", 1).is_ok());
    ks.hset("h3", &[("f".into(), b("not a number"))]).unwrap();
    assert!(ks.hincrby("h3", "f", 1).is_err());
    assert_memory_matches(&ks);
}

#[test]
fn a_key_expired_on_access_is_reported() {
    let mut ks = Keyspace::new();
    ks.set(
        "k".into(),
        Bytes::from("v"),
        Some(std::time::Duration::from_millis(5)),
        SetCondition::Always,
    );
    thread::sleep(std::time::Duration::from_millis(20));
    assert!(ks.get("k").unwrap().is_none());
    assert_eq!(ks.take_expired(), ["k"]);
    assert!(ks.take_expired().is_empty());
}

#[test]
fn lru_eviction_makes_room() {
    let config = ShardConfig {
        max_memory: Some(one_entry_limit()),
        eviction_policy: EvictionPolicy::AllKeysLru,
        ..ShardConfig::default()
    };
    let mut ks = Keyspace::with_config(config);

    assert_eq!(
        ks.set("a".into(), Bytes::from("val"), None, SetCondition::Always),
        SetResult::Ok
    );

    // this should trigger eviction of "a" to make room
    assert_eq!(
        ks.set("b".into(), Bytes::from("val"), None, SetCondition::Always),
        SetResult::Ok
    );

    // "a" should have been evicted
    assert!(!ks.exists("a"));
    assert!(ks.exists("b"));
}

#[test]
fn a_write_too_large_for_the_limit_evicts_nothing() {
    let config = ShardConfig {
        max_memory: Some(one_entry_limit() * 4),
        eviction_policy: EvictionPolicy::AllKeysLru,
        ..ShardConfig::default()
    };
    let mut ks = Keyspace::with_config(config);
    for key in ["a", "b"] {
        assert_eq!(
            ks.set(key.into(), Bytes::from("val"), None, SetCondition::Always),
            SetResult::Ok
        );
    }

    let huge = Bytes::from(vec![0u8; one_entry_limit() * 8]);
    assert_eq!(
        ks.set("c".into(), huge, None, SetCondition::Always),
        SetResult::OutOfMemory
    );
    assert!(
        ks.exists("a") && ks.exists("b"),
        "keys were evicted for nothing"
    );
    assert!(ks.take_evicted().is_empty());
}

/// A keyspace under LRU eviction that has room for the keys it holds now
/// and `room` more bytes.
fn lru_capped(ks: &mut Keyspace, room: usize) {
    cap_memory(ks, room);
    let max = ks.config.max_memory;
    ks.update_memory_config(max, EvictionPolicy::AllKeysLru);
}

#[test]
fn lmove_and_copy_never_evict_their_source() {
    let mut ks = Keyspace::new();
    ks.rpush("list", &[Bytes::from("a"), Bytes::from("b")])
        .unwrap();
    ks.set("str".into(), Bytes::from("v"), None, SetCondition::Always);
    lru_capped(&mut ks, 0);

    // a new destination needs room, and only the source could make it
    assert_eq!(
        ks.lmove("list", "dest", ListSide::Left, ListSide::Left),
        Err(WriteError::OutOfMemory)
    );
    assert_eq!(ks.llen("list"), Ok(2));
    assert!(ks.take_evicted().is_empty());

    // the copy makes room by evicting the list, not the string it reads
    assert_eq!(ks.copy("str", "copy", false), Ok(true));
    assert!(ks.exists("str"));
    assert_eq!(ks.take_evicted(), ["list"]);
}

#[test]
fn growing_writes_check_memory_before_allocating() {
    let mut ks = Keyspace::new();
    ks.rpush("list", &[Bytes::from("a")]).unwrap();
    cap_memory(&mut ks, 100);
    let big = Bytes::from(vec![b'x'; 10_000]);
    assert_eq!(ks.lset("list", 0, big), Err(LsetError::OutOfMemory));
    assert_eq!(
        ks.setrange("s", 1_000_000, b"x"),
        Err(WriteError::OutOfMemory)
    );
    assert_eq!(ks.setbit("b", 8_000_000, 1), Err(WriteError::OutOfMemory));
    assert!(!ks.exists("s") && !ks.exists("b"));
    assert_memory_matches(&ks);
}

#[test]
fn setrange_with_an_empty_value_changes_nothing() {
    let mut ks = Keyspace::new();
    assert_eq!(ks.setrange("missing", 1_000_000, b""), Ok(0));
    assert!(!ks.exists("missing"));
    ks.set("k".into(), Bytes::from("abc"), None, SetCondition::Always);
    assert_eq!(ks.setrange("k", 10, b""), Ok(3));
    assert_eq!(
        ks.get("k").unwrap(),
        Some(Value::String(Bytes::from("abc")))
    );
}

#[test]
fn lmove_rotating_a_one_element_list_keeps_its_ttl() {
    let mut ks = Keyspace::new();
    ks.rpush("list", &[Bytes::from("only")]).unwrap();
    assert!(ks.expire("list", 100));
    assert_eq!(
        ks.lmove("list", "list", ListSide::Left, ListSide::Right),
        Ok(Some(Bytes::from("only")))
    );
    assert!(matches!(ks.ttl("list"), TtlResult::Seconds(_)));
}

/// Caps `ks` at its current usage plus `room` bytes, without eviction.
fn cap_memory(ks: &mut Keyspace, room: usize) {
    let used = ks.stats().used_bytes;
    let max = (used + room) * 100 / memory::MEMORY_SAFETY_MARGIN_PERCENT + 1;
    ks.update_memory_config(Some(max), EvictionPolicy::NoEviction);
}

#[test]
fn a_store_result_too_large_keeps_the_old_destination() {
    let mut ks = Keyspace::new();
    let members: Vec<String> = (0..1000).map(|i| format!("member-{i}")).collect();
    ks.sadd("src", &members).unwrap();
    ks.sadd("dest", &["old".to_owned()]).unwrap();
    let scored: Vec<(f64, String)> = members.iter().map(|m| (1.0, m.clone())).collect();
    ks.zadd("zsrc", &scored, &ZAddFlags::default()).unwrap();
    ks.zadd("zdest", &[(1.0, "old".into())], &ZAddFlags::default())
        .unwrap();
    cap_memory(&mut ks, 100);

    let keys = ["src".to_owned()];
    assert_eq!(ks.sunionstore("dest", &keys), Err(WriteError::OutOfMemory));
    assert!(ks.sismember("dest", "old").unwrap());

    let keys = ["zsrc".to_owned()];
    assert_eq!(ks.zunionstore("zdest", &keys), Err(WriteError::OutOfMemory));
    assert_eq!(ks.zscore("zdest", "old").unwrap(), Some(1.0));
    assert_memory_matches(&ks);
}

#[test]
fn safety_margin_rejects_near_raw_limit() {
    // the effective limit equals one small entry, so a second entry is
    // rejected even though the raw limit has headroom left
    let limit = (SMALL_ENTRY * 100).div_ceil(memory::MEMORY_SAFETY_MARGIN_PERCENT);
    assert_eq!(memory::effective_limit(limit), SMALL_ENTRY);
    assert!(limit > SMALL_ENTRY);
    let config = ShardConfig {
        max_memory: Some(limit),
        eviction_policy: EvictionPolicy::NoEviction,
        ..ShardConfig::default()
    };
    let mut ks = Keyspace::with_config(config);

    assert_eq!(
        ks.set("a".into(), Bytes::from("val"), None, SetCondition::Always),
        SetResult::Ok
    );

    let result = ks.set("b".into(), Bytes::from("val"), None, SetCondition::Always);
    assert_eq!(result, SetResult::OutOfMemory);
}

#[test]
fn overwrite_same_size_succeeds_at_limit() {
    let config = ShardConfig {
        max_memory: Some(one_entry_limit()),
        eviction_policy: EvictionPolicy::NoEviction,
        ..ShardConfig::default()
    };
    let mut ks = Keyspace::with_config(config);

    assert_eq!(
        ks.set("a".into(), Bytes::from("val"), None, SetCondition::Always),
        SetResult::Ok
    );

    // overwriting with same-size value should succeed — no net increase
    assert_eq!(
        ks.set("a".into(), Bytes::from("new"), None, SetCondition::Always),
        SetResult::Ok
    );
    assert_eq!(
        ks.get("a").unwrap(),
        Some(Value::String(Bytes::from("new")))
    );
}

#[test]
fn overwrite_larger_value_respects_limit() {
    let config = ShardConfig {
        max_memory: Some(one_entry_limit()),
        eviction_policy: EvictionPolicy::NoEviction,
        ..ShardConfig::default()
    };
    let mut ks = Keyspace::with_config(config);

    assert_eq!(
        ks.set("a".into(), Bytes::from("val"), None, SetCondition::Always),
        SetResult::Ok
    );

    // overwriting with a much larger value should fail if it exceeds limit
    let big_value = "x".repeat(200);
    let result = ks.set(
        "a".into(),
        Bytes::from(big_value),
        None,
        SetCondition::Always,
    );
    assert_eq!(result, SetResult::OutOfMemory);

    // original value should still be intact
    assert_eq!(
        ks.get("a").unwrap(),
        Some(Value::String(Bytes::from("val")))
    );
}

// -- iter_entries tests --

#[test]
fn iter_entries_returns_live_entries() {
    let mut ks = Keyspace::new();
    ks.set("a".into(), Bytes::from("1"), None, SetCondition::Always);
    ks.set(
        "b".into(),
        Bytes::from("2"),
        Some(Duration::from_secs(100)),
        SetCondition::Always,
    );

    let entries: Vec<_> = ks.iter_entries().collect();
    assert_eq!(entries.len(), 2);
}

#[test]
fn iter_entries_skips_expired() {
    let mut ks = Keyspace::new();
    ks.set(
        "dead".into(),
        Bytes::from("gone"),
        Some(Duration::from_millis(1)),
        SetCondition::Always,
    );
    ks.set(
        "alive".into(),
        Bytes::from("here"),
        None,
        SetCondition::Always,
    );
    thread::sleep(Duration::from_millis(10));

    let entries: Vec<_> = ks.iter_entries().collect();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].0, "alive");
}

#[test]
fn iter_entries_ttl_for_no_expiry() {
    let mut ks = Keyspace::new();
    ks.set(
        "permanent".into(),
        Bytes::from("val"),
        None,
        SetCondition::Always,
    );

    let entries: Vec<_> = ks.iter_entries().collect();
    assert_eq!(entries[0].2, -1);
}

// -- restore tests --

#[test]
fn restore_adds_entry() {
    let mut ks = Keyspace::new();
    ks.restore("restored".into(), Value::String(Bytes::from("data")), None);
    assert_eq!(
        ks.get("restored").unwrap(),
        Some(Value::String(Bytes::from("data")))
    );
    assert_eq!(ks.stats().key_count, 1);
}

#[test]
fn restore_with_zero_ttl_expires_immediately() {
    let mut ks = Keyspace::new();
    ks.restore(
        "short-lived".into(),
        Value::String(Bytes::from("data")),
        Some(Duration::ZERO),
    );
    assert_eq!(ks.get("short-lived"), Ok(None));
}

#[test]
fn restore_overwrites_existing() {
    let mut ks = Keyspace::new();
    ks.set("key".into(), Bytes::from("old"), None, SetCondition::Always);
    ks.restore("key".into(), Value::String(Bytes::from("new")), None);
    assert_eq!(
        ks.get("key").unwrap(),
        Some(Value::String(Bytes::from("new")))
    );
    assert_eq!(ks.stats().key_count, 1);
}

#[test]
fn restore_bypasses_memory_limit() {
    let config = ShardConfig {
        max_memory: Some(50), // very small
        eviction_policy: EvictionPolicy::NoEviction,
        ..ShardConfig::default()
    };
    let mut ks = Keyspace::with_config(config);

    // normal set would fail due to memory limit
    ks.restore(
        "big".into(),
        Value::String(Bytes::from("x".repeat(200))),
        None,
    );
    assert_eq!(ks.stats().key_count, 1);
}

#[test]
fn no_limit_never_rejects() {
    // default config has no memory limit
    let mut ks = Keyspace::new();
    for i in 0..100 {
        assert_eq!(
            ks.set(
                format!("key:{i}"),
                Bytes::from("value"),
                None,
                SetCondition::Always
            ),
            SetResult::Ok
        );
    }
    assert_eq!(ks.len(), 100);
}

#[test]
fn clear_removes_all_keys() {
    let mut ks = Keyspace::new();
    ks.set("a".into(), Bytes::from("1"), None, SetCondition::Always);
    ks.set(
        "b".into(),
        Bytes::from("2"),
        Some(Duration::from_secs(60)),
        SetCondition::Always,
    );
    ks.lpush("list", &[Bytes::from("x")]).unwrap();

    assert_eq!(ks.len(), 3);
    assert!(ks.stats().used_bytes > 0);
    assert_eq!(ks.stats().keys_with_expiry, 1);

    ks.clear();

    assert_eq!(ks.len(), 0);
    assert!(ks.is_empty());
    assert_eq!(ks.stats().used_bytes, 0);
    assert_eq!(ks.stats().keys_with_expiry, 0);
}

// --- scan ---

#[test]
fn scan_returns_keys() {
    let mut ks = Keyspace::new();
    ks.set("key1".into(), Bytes::from("a"), None, SetCondition::Always);
    ks.set("key2".into(), Bytes::from("b"), None, SetCondition::Always);
    ks.set("key3".into(), Bytes::from("c"), None, SetCondition::Always);

    let (cursor, keys) = ks.scan_keys(0, 10, None);
    assert_eq!(cursor, 0); // complete in one pass
    assert_eq!(keys.len(), 3);
}

#[test]
fn scan_empty_keyspace() {
    let ks = Keyspace::new();
    let (cursor, keys) = ks.scan_keys(0, 10, None);
    assert_eq!(cursor, 0);
    assert!(keys.is_empty());
}

#[test]
fn scan_with_pattern() {
    let mut ks = Keyspace::new();
    ks.set(
        "user:1".into(),
        Bytes::from("a"),
        None,
        SetCondition::Always,
    );
    ks.set(
        "user:2".into(),
        Bytes::from("b"),
        None,
        SetCondition::Always,
    );
    ks.set(
        "item:1".into(),
        Bytes::from("c"),
        None,
        SetCondition::Always,
    );

    let (cursor, keys) = ks.scan_keys(0, 10, Some("user:*"));
    assert_eq!(cursor, 0);
    assert_eq!(keys.len(), 2);
    for k in &keys {
        assert!(k.starts_with("user:"));
    }
}

#[test]
fn scan_with_count_limit() {
    let mut ks = Keyspace::new();
    for i in 0..10 {
        ks.set(
            format!("k{i}"),
            Bytes::from("v"),
            None,
            SetCondition::Always,
        );
    }

    // first batch
    let (cursor, keys) = ks.scan_keys(0, 3, None);
    assert!(!keys.is_empty());
    assert!(keys.len() <= 3);

    // if there are more keys, cursor should be non-zero
    if cursor != 0 {
        let (cursor2, keys2) = ks.scan_keys(cursor, 3, None);
        assert!(!keys2.is_empty());
        // continue until complete
        let _ = (cursor2, keys2);
    }
}

#[test]
fn scan_skips_expired_keys() {
    let mut ks = Keyspace::new();
    ks.set("live".into(), Bytes::from("a"), None, SetCondition::Always);
    ks.set(
        "expired".into(),
        Bytes::from("b"),
        Some(Duration::from_millis(1)),
        SetCondition::Always,
    );

    std::thread::sleep(Duration::from_millis(5));

    let (_, keys) = ks.scan_keys(0, 10, None);
    assert_eq!(keys.len(), 1);
    assert_eq!(keys[0], "live");
}

// --- persist/pttl/pexpire ---

#[test]
fn persist_removes_expiry() {
    let mut ks = Keyspace::new();
    ks.set(
        "key".into(),
        Bytes::from("val"),
        Some(Duration::from_secs(60)),
        SetCondition::Always,
    );
    assert!(matches!(ks.ttl("key"), TtlResult::Seconds(_)));

    assert!(ks.persist("key"));
    assert_eq!(ks.ttl("key"), TtlResult::NoExpiry);
    assert_eq!(ks.stats().keys_with_expiry, 0);
}

#[test]
fn persist_returns_false_without_expiry() {
    let mut ks = Keyspace::new();
    ks.set("key".into(), Bytes::from("val"), None, SetCondition::Always);
    assert!(!ks.persist("key"));
}

#[test]
fn persist_returns_false_for_missing_key() {
    let mut ks = Keyspace::new();
    assert!(!ks.persist("missing"));
}

#[test]
fn pttl_returns_milliseconds() {
    let mut ks = Keyspace::new();
    ks.set(
        "key".into(),
        Bytes::from("val"),
        Some(Duration::from_secs(60)),
        SetCondition::Always,
    );
    match ks.pttl("key") {
        TtlResult::Milliseconds(ms) => assert!(ms > 59_000 && ms <= 60_000),
        other => panic!("expected Milliseconds, got {other:?}"),
    }
}

#[test]
fn pttl_no_expiry() {
    let mut ks = Keyspace::new();
    ks.set("key".into(), Bytes::from("val"), None, SetCondition::Always);
    assert_eq!(ks.pttl("key"), TtlResult::NoExpiry);
}

#[test]
fn pttl_not_found() {
    let mut ks = Keyspace::new();
    assert_eq!(ks.pttl("missing"), TtlResult::NotFound);
}

#[test]
fn pexpire_sets_ttl_in_millis() {
    let mut ks = Keyspace::new();
    ks.set("key".into(), Bytes::from("val"), None, SetCondition::Always);
    assert!(ks.pexpire("key", 5000));
    match ks.pttl("key") {
        TtlResult::Milliseconds(ms) => assert!(ms > 4000 && ms <= 5000),
        other => panic!("expected Milliseconds, got {other:?}"),
    }
    assert_eq!(ks.stats().keys_with_expiry, 1);
}

#[test]
fn pexpire_missing_key_returns_false() {
    let mut ks = Keyspace::new();
    assert!(!ks.pexpire("missing", 5000));
}

#[test]
fn pexpire_overwrites_existing_ttl() {
    let mut ks = Keyspace::new();
    ks.set(
        "key".into(),
        Bytes::from("val"),
        Some(Duration::from_secs(60)),
        SetCondition::Always,
    );
    assert!(ks.pexpire("key", 500));
    match ks.pttl("key") {
        TtlResult::Milliseconds(ms) => assert!(ms <= 500),
        other => panic!("expected Milliseconds, got {other:?}"),
    }
    // expiry count shouldn't double-count
    assert_eq!(ks.stats().keys_with_expiry, 1);
}

// --- expireat / pexpireat ---

#[test]
fn expireat_sets_expiry_on_existing_key() {
    use std::time::{SystemTime, UNIX_EPOCH};
    let mut ks = Keyspace::new();
    ks.set("k".into(), Bytes::from("v"), None, SetCondition::Always);
    let future_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 60;
    assert!(ks.expireat("k", future_secs));
    assert!(matches!(ks.ttl("k"), TtlResult::Seconds(_)));
    assert_eq!(ks.stats().keys_with_expiry, 1);
}

#[test]
fn expireat_missing_key_returns_false() {
    let mut ks = Keyspace::new();
    assert!(!ks.expireat("missing", 9_999_999_999));
}

#[test]
fn expireat_does_not_double_count_expiry() {
    use std::time::{SystemTime, UNIX_EPOCH};
    let mut ks = Keyspace::new();
    let base = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    ks.set(
        "k".into(),
        Bytes::from("v"),
        Some(Duration::from_secs(30)),
        SetCondition::Always,
    );
    assert_eq!(ks.stats().keys_with_expiry, 1);
    assert!(ks.expireat("k", base + 120));
    assert_eq!(ks.stats().keys_with_expiry, 1);
}

#[test]
fn pexpireat_sets_expiry_in_ms() {
    use std::time::{SystemTime, UNIX_EPOCH};
    let mut ks = Keyspace::new();
    ks.set("k".into(), Bytes::from("v"), None, SetCondition::Always);
    let future_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
        + 60_000;
    assert!(ks.pexpireat("k", future_ms));
    assert!(matches!(ks.pttl("k"), TtlResult::Milliseconds(_)));
    assert_eq!(ks.stats().keys_with_expiry, 1);
}

#[test]
fn pexpireat_missing_key_returns_false() {
    let mut ks = Keyspace::new();
    assert!(!ks.pexpireat("missing", 9_999_999_999_000));
}

// --- keys tests ---

#[test]
fn keys_match_all() {
    let mut ks = Keyspace::new();
    ks.set("a".into(), Bytes::from("1"), None, SetCondition::Always);
    ks.set("b".into(), Bytes::from("2"), None, SetCondition::Always);
    ks.set("c".into(), Bytes::from("3"), None, SetCondition::Always);
    let mut result = ks.keys("*");
    result.sort();
    assert_eq!(result, vec!["a", "b", "c"]);
}

#[test]
fn keys_with_pattern() {
    let mut ks = Keyspace::new();
    ks.set(
        "user:1".into(),
        Bytes::from("a"),
        None,
        SetCondition::Always,
    );
    ks.set(
        "user:2".into(),
        Bytes::from("b"),
        None,
        SetCondition::Always,
    );
    ks.set(
        "item:1".into(),
        Bytes::from("c"),
        None,
        SetCondition::Always,
    );
    let mut result = ks.keys("user:*");
    result.sort();
    assert_eq!(result, vec!["user:1", "user:2"]);
}

#[test]
fn keys_skips_expired() {
    let mut ks = Keyspace::new();
    ks.set("live".into(), Bytes::from("a"), None, SetCondition::Always);
    ks.set(
        "dead".into(),
        Bytes::from("b"),
        Some(Duration::from_millis(1)),
        SetCondition::Always,
    );
    thread::sleep(Duration::from_millis(5));
    let result = ks.keys("*");
    assert_eq!(result, vec!["live"]);
}

#[test]
fn keys_empty_keyspace() {
    let ks = Keyspace::new();
    assert!(ks.keys("*").is_empty());
}

// --- rename tests ---

#[test]
fn rename_basic() {
    let mut ks = Keyspace::new();
    ks.set(
        "old".into(),
        Bytes::from("value"),
        None,
        SetCondition::Always,
    );
    ks.rename("old", "new").unwrap();
    assert!(!ks.exists("old"));
    assert_eq!(
        ks.get("new").unwrap(),
        Some(Value::String(Bytes::from("value")))
    );
}

#[test]
fn rename_preserves_expiry() {
    let mut ks = Keyspace::new();
    ks.set(
        "old".into(),
        Bytes::from("val"),
        Some(Duration::from_secs(60)),
        SetCondition::Always,
    );
    ks.rename("old", "new").unwrap();
    match ks.ttl("new") {
        TtlResult::Seconds(s) => assert!((58..=60).contains(&s)),
        other => panic!("expected TTL preserved, got {other:?}"),
    }
}

#[test]
fn rename_overwrites_destination() {
    let mut ks = Keyspace::new();
    ks.set(
        "src".into(),
        Bytes::from("new_val"),
        None,
        SetCondition::Always,
    );
    ks.set(
        "dst".into(),
        Bytes::from("old_val"),
        None,
        SetCondition::Always,
    );
    ks.rename("src", "dst").unwrap();
    assert!(!ks.exists("src"));
    assert_eq!(
        ks.get("dst").unwrap(),
        Some(Value::String(Bytes::from("new_val")))
    );
    assert_eq!(ks.len(), 1);
}

#[test]
fn rename_missing_key_returns_error() {
    let mut ks = Keyspace::new();
    let err = ks.rename("missing", "new").unwrap_err();
    assert_eq!(err, RenameError::NoSuchKey);
}

#[test]
fn rename_same_key() {
    let mut ks = Keyspace::new();
    ks.set("key".into(), Bytes::from("val"), None, SetCondition::Always);
    // renaming to itself should succeed (Redis behavior)
    ks.rename("key", "key").unwrap();
    assert_eq!(
        ks.get("key").unwrap(),
        Some(Value::String(Bytes::from("val")))
    );
}

#[test]
fn rename_tracks_memory() {
    let mut ks = Keyspace::new();
    ks.set(
        "old".into(),
        Bytes::from("value"),
        None,
        SetCondition::Always,
    );
    let before = ks.stats().used_bytes;
    ks.rename("old", "new").unwrap();
    let after = ks.stats().used_bytes;
    // same key length, so memory should be the same
    assert_eq!(before, after);
    assert_eq!(ks.stats().key_count, 1);
}

#[test]
fn zero_ttl_expires_immediately() {
    let mut ks = Keyspace::new();
    ks.set(
        "key".into(),
        Bytes::from("val"),
        Some(Duration::ZERO),
        SetCondition::Always,
    );

    // key should be expired immediately
    std::thread::sleep(Duration::from_millis(1));
    assert!(ks.get("key").unwrap().is_none());
}

#[test]
fn very_small_ttl_expires_quickly() {
    let mut ks = Keyspace::new();
    ks.set(
        "key".into(),
        Bytes::from("val"),
        Some(Duration::from_millis(1)),
        SetCondition::Always,
    );

    std::thread::sleep(Duration::from_millis(5));
    assert!(ks.get("key").unwrap().is_none());
}

#[test]
fn count_keys_in_slot_empty() {
    let ks = Keyspace::new();
    assert_eq!(ks.count_keys_in_slot(0), 0);
}

#[test]
fn count_keys_in_slot_matches() {
    let mut ks = Keyspace::new();
    // insert a few keys and count those in a specific slot
    ks.set("a".into(), Bytes::from("1"), None, SetCondition::Always);
    ks.set("b".into(), Bytes::from("2"), None, SetCondition::Always);
    ks.set("c".into(), Bytes::from("3"), None, SetCondition::Always);

    let slot_a = ember_protocol::slots::key_slot(b"a");
    let count = ks.count_keys_in_slot(slot_a);
    // at minimum, "a" should be in its own slot
    assert!(count >= 1);
}

#[test]
fn count_keys_in_slot_skips_expired() {
    let mut ks = Keyspace::new();
    let slot = ember_protocol::slots::key_slot(b"temp");
    ks.set(
        "temp".into(),
        Bytes::from("gone"),
        Some(Duration::from_millis(0)),
        SetCondition::Always,
    );
    // key is expired — should not be counted
    thread::sleep(Duration::from_millis(5));
    assert_eq!(ks.count_keys_in_slot(slot), 0);
}

#[test]
fn get_keys_in_slot_returns_matching() {
    let mut ks = Keyspace::new();
    ks.set("x".into(), Bytes::from("1"), None, SetCondition::Always);
    ks.set("y".into(), Bytes::from("2"), None, SetCondition::Always);

    let slot_x = ember_protocol::slots::key_slot(b"x");
    let keys = ks.get_keys_in_slot(slot_x, 100);
    assert!(keys.contains(&"x".to_string()));
}

#[test]
fn get_keys_in_slot_respects_count_limit() {
    let mut ks = Keyspace::new();
    // insert several keys — some might share a slot
    for i in 0..100 {
        ks.set(
            format!("key:{i}"),
            Bytes::from("v"),
            None,
            SetCondition::Always,
        );
    }
    // ask for at most 3 keys from slot 0
    let keys = ks.get_keys_in_slot(0, 3);
    assert!(keys.len() <= 3);
}

// --- key_version (WATCH support) ---
//
// Version tracking uses a lazily-populated side table. `key_version()`
// inserts the key into the table on first call (simulating WATCH).
// Subsequent mutations only bump the version if the key is tracked.

#[test]
fn key_version_changes_when_a_watched_missing_key_is_created() {
    let mut ks = Keyspace::new();
    let v1 = ks.key_version("k");
    ks.set("k".into(), Bytes::from("v"), None, SetCondition::Always);
    ks.del("k");
    assert_ne!(ks.key_version("k"), v1);
}

#[test]
fn key_version_changes_on_set() {
    let mut ks = Keyspace::new();
    ks.set("k".into(), Bytes::from("v1"), None, SetCondition::Always);
    // first call registers the key in the version table (like WATCH)
    let v1 = ks.key_version("k");
    ks.set("k".into(), Bytes::from("v2"), None, SetCondition::Always);
    let v2 = ks.key_version("k");
    assert!(v2 > v1, "version should increase on overwrite");
}

#[test]
fn key_version_changes_when_a_key_is_deleted_and_recreated() {
    let mut ks = Keyspace::new();
    ks.set("k".into(), Bytes::from("v"), None, SetCondition::Always);
    let v1 = ks.key_version("k");
    ks.del("k");
    ks.set("k".into(), Bytes::from("new"), None, SetCondition::Always);
    assert_ne!(ks.key_version("k"), v1);
}

#[test]
fn key_version_changes_when_the_keyspace_is_flushed_and_refilled() {
    let mut ks = Keyspace::new();
    ks.set("k".into(), Bytes::from("v"), None, SetCondition::Always);
    let v1 = ks.key_version("k");
    ks.clear();
    ks.set("k".into(), Bytes::from("v"), None, SetCondition::Always);
    assert_ne!(ks.key_version("k"), v1);
}

#[test]
fn key_version_changes_when_a_key_expires() {
    let mut ks = Keyspace::new();
    ks.set("k".into(), Bytes::from("v"), None, SetCondition::Always);
    ks.pexpire("k", 1);
    let v1 = ks.key_version("k");
    std::thread::sleep(Duration::from_millis(5));
    assert_ne!(ks.key_version("k"), v1);
}

#[test]
fn key_version_changes_on_list_push() {
    let mut ks = Keyspace::new();
    ks.lpush("list", &[Bytes::from("a")]).unwrap();
    let v1 = ks.key_version("list");
    ks.rpush("list", &[Bytes::from("b")]).unwrap();
    let v2 = ks.key_version("list");
    assert!(v2 > v1, "version should increase on rpush");
}

#[test]
fn key_version_changes_on_hash_set() {
    let mut ks = Keyspace::new();
    ks.hset("h", &[("f1".into(), Bytes::from("v1"))]).unwrap();
    let v1 = ks.key_version("h");
    ks.hset("h", &[("f2".into(), Bytes::from("v2"))]).unwrap();
    let v2 = ks.key_version("h");
    assert!(v2 > v1, "version should increase on hset");
}

#[test]
fn key_version_changes_on_expire() {
    let mut ks = Keyspace::new();
    ks.set("k".into(), Bytes::from("v"), None, SetCondition::Always);
    let v1 = ks.key_version("k");
    ks.expire("k", 100);
    let v2 = ks.key_version("k");
    assert!(v2 > v1, "version should increase on expire");
}

#[test]
fn key_version_stable_without_watch() {
    // if key_version is never called, mutations don't create
    // version entries — the side table stays empty
    let mut ks = Keyspace::new();
    ks.set("a".into(), Bytes::from("1"), None, SetCondition::Always);
    ks.set("a".into(), Bytes::from("2"), None, SetCondition::Always);
    // first call to key_version returns a snapshot
    let v1 = ks.key_version("a");
    // no mutation between calls — version is stable
    let v2 = ks.key_version("a");
    assert_eq!(v1, v2, "version should be stable without mutations");
}

// --- copy tests ---

#[test]
fn copy_basic() {
    let mut ks = Keyspace::new();
    ks.set(
        "src".into(),
        Bytes::from("hello"),
        None,
        SetCondition::Always,
    );
    assert_eq!(ks.copy("src", "dst", false), Ok(true));
    assert_eq!(
        ks.get("dst").unwrap(),
        Some(Value::String(Bytes::from("hello")))
    );
    // source should still exist
    assert!(ks.exists("src"));
}

#[test]
fn copy_preserves_expiry() {
    let mut ks = Keyspace::new();
    ks.set(
        "src".into(),
        Bytes::from("val"),
        Some(Duration::from_secs(60)),
        SetCondition::Always,
    );
    assert_eq!(ks.copy("src", "dst", false), Ok(true));
    match ks.ttl("dst") {
        TtlResult::Seconds(s) => assert!((58..=60).contains(&s)),
        other => panic!("expected TTL preserved, got {other:?}"),
    }
}

#[test]
fn copy_no_replace_returns_false() {
    let mut ks = Keyspace::new();
    ks.set("src".into(), Bytes::from("a"), None, SetCondition::Always);
    ks.set("dst".into(), Bytes::from("b"), None, SetCondition::Always);
    assert_eq!(ks.copy("src", "dst", false), Ok(false));
    // destination should be unchanged
    assert_eq!(
        ks.get("dst").unwrap(),
        Some(Value::String(Bytes::from("b")))
    );
}

#[test]
fn copy_replace_overwrites() {
    let mut ks = Keyspace::new();
    ks.set("src".into(), Bytes::from("new"), None, SetCondition::Always);
    ks.set("dst".into(), Bytes::from("old"), None, SetCondition::Always);
    assert_eq!(ks.copy("src", "dst", true), Ok(true));
    assert_eq!(
        ks.get("dst").unwrap(),
        Some(Value::String(Bytes::from("new")))
    );
}

#[test]
fn copy_missing_source() {
    let mut ks = Keyspace::new();
    assert_eq!(ks.copy("missing", "dst", false), Err(CopyError::NoSuchKey));
}

#[test]
fn copy_tracks_memory() {
    let mut ks = Keyspace::new();
    ks.set(
        "src".into(),
        Bytes::from("value"),
        None,
        SetCondition::Always,
    );
    let before = ks.stats().used_bytes;
    ks.copy("src", "dst", false).unwrap();
    let after = ks.stats().used_bytes;
    // memory should roughly double (two entries with same value)
    assert!(after > before);
    assert_eq!(ks.stats().key_count, 2);
}

// --- random_key ---

#[test]
fn random_key_empty() {
    let mut ks = Keyspace::new();
    assert_eq!(ks.random_key(), None);
}

#[test]
fn random_key_returns_existing() {
    let mut ks = Keyspace::new();
    ks.set(
        "only".into(),
        Bytes::from("val"),
        None,
        SetCondition::Always,
    );
    assert_eq!(ks.random_key(), Some("only".into()));
}

// --- touch ---

#[test]
fn touch_existing_key() {
    let mut ks = Keyspace::new();
    ks.set("k".into(), Bytes::from("v"), None, SetCondition::Always);
    assert!(ks.touch("k"));
}

#[test]
fn touch_missing_key() {
    let mut ks = Keyspace::new();
    assert!(!ks.touch("missing"));
}

// --- sort ---

#[test]
fn sort_list_numeric() {
    let mut ks = Keyspace::new();
    let _ = ks.lpush(
        "nums",
        &[Bytes::from("3"), Bytes::from("1"), Bytes::from("2")],
    );
    let result = ks.sort("nums", false, false, None).unwrap();
    assert_eq!(
        result,
        vec![Bytes::from("1"), Bytes::from("2"), Bytes::from("3")]
    );
}

#[test]
fn sort_list_alpha_desc() {
    let mut ks = Keyspace::new();
    let _ = ks.lpush(
        "words",
        &[
            Bytes::from("banana"),
            Bytes::from("apple"),
            Bytes::from("cherry"),
        ],
    );
    let result = ks.sort("words", true, true, None).unwrap();
    assert_eq!(
        result,
        vec![
            Bytes::from("cherry"),
            Bytes::from("banana"),
            Bytes::from("apple")
        ]
    );
}

#[test]
fn sort_with_limit() {
    let mut ks = Keyspace::new();
    let _ = ks.lpush(
        "nums",
        &[
            Bytes::from("4"),
            Bytes::from("3"),
            Bytes::from("2"),
            Bytes::from("1"),
        ],
    );
    let result = ks.sort("nums", false, false, Some((1, 2))).unwrap();
    assert_eq!(result, vec![Bytes::from("2"), Bytes::from("3")]);
}

#[test]
fn sort_set_alpha() {
    let mut ks = Keyspace::new();
    let members: Vec<String> = vec!["c".into(), "a".into(), "b".into()];
    let _ = ks.sadd("myset", &members);
    let result = ks.sort("myset", false, true, None).unwrap();
    assert_eq!(
        result,
        vec![Bytes::from("a"), Bytes::from("b"), Bytes::from("c")]
    );
}

#[test]
fn sort_missing_key() {
    let mut ks = Keyspace::new();
    let result = ks.sort("nope", false, false, None).unwrap();
    assert!(result.is_empty());
}

#[test]
fn sort_wrong_type() {
    let mut ks = Keyspace::new();
    ks.set(
        "str".into(),
        Bytes::from("hello"),
        None,
        SetCondition::Always,
    );
    assert_eq!(
        ks.sort("str", false, false, None),
        Err(SortError::WrongType)
    );
}

#[test]
fn sort_refuses_nan() {
    let mut ks = Keyspace::new();
    let mut items: Vec<Bytes> = (0..40).map(|i| Bytes::from(i.to_string())).collect();
    items.push(Bytes::from("NaN"));
    let _ = ks.rpush("nums", &items);
    assert_eq!(
        ks.sort("nums", false, false, None),
        Err(SortError::NotANumber)
    );
}

#[test]
fn smove_onto_the_same_set_changes_nothing() {
    let mut ks = Keyspace::new();
    ks.sadd("s", &["only".into()]).unwrap();
    ks.expire("s", 100);
    assert_eq!(ks.smove("s", "s", "only"), Ok(true));
    assert_eq!(ks.smove("s", "s", "missing"), Ok(false));
    // moving the last member out and back used to drop the TTL
    assert!(matches!(ks.ttl("s"), TtlResult::Seconds(_)));
}

#[test]
fn copy_over_expired_earlier_dest_does_not_panic_oob() {
    // Regression for C-1: `dest` sits at index 0, `src` sits at index 1 (last).
    // Expiring `dest` via `swap_remove_index(0)` moves `src` to index 0;
    // `copy` must not index `entries[1]` after expiring `dest`.
    for replace in [false, true] {
        let mut ks = Keyspace::new();
        ks.set(
            "dest".into(),
            Bytes::from("old"),
            Some(Duration::from_millis(1)),
            SetCondition::Always,
        );
        ks.set(
            "src".into(),
            Bytes::from("fresh"),
            None,
            SetCondition::Always,
        );
        thread::sleep(Duration::from_millis(15));

        assert_eq!(ks.copy("src", "dest", replace), Ok(true));
        assert_eq!(ks.get_string("dest").unwrap(), Some(Bytes::from("fresh")));
        assert_eq!(ks.get_string("src").unwrap(), Some(Bytes::from("fresh")));
        assert_memory_matches(&ks);
    }
}

#[test]
fn versions_table_bounded_by_bytes_and_shrunk_on_reset() {
    let mut ks = Keyspace::new();
    let big_prefix = "k".repeat(256 * 1024); // 256 KiB per key
    let mut first_ver = None;
    for i in 0..80 {
        let key = format!("{big_prefix}-{i}");
        let v = ks.key_version(&key);
        if i == 0 {
            first_ver = Some(v);
        }
        assert!(
            ks.version_bytes <= MAX_TRACKED_VERSION_BYTES,
            "version_bytes={} exceeded limit",
            ks.version_bytes
        );
    }
    // 80 * 256 KiB = 20 MiB > 16 MiB, so forget_versions() must have triggered
    // and invalidated the first key's version.
    let first_key = format!("{big_prefix}-0");
    assert_ne!(ks.key_version(&first_key), first_ver.unwrap());

    ks.clear();
    assert_eq!(ks.version_bytes, 0);
    assert_eq!(ks.versions.capacity(), 0);
}

#[test]
fn clear_shrinks_large_entries_and_expiring_tables() {
    let mut ks = Keyspace::new();
    for i in 0..1500 {
        ks.set(
            format!("k{i}"),
            Bytes::from_static(b"v"),
            Some(Duration::from_secs(60)),
            SetCondition::Always,
        );
    }
    assert!(ks.entries.capacity() > 1024);
    assert!(ks.expiring.capacity() > 1024);

    ks.clear();
    assert_eq!(ks.entries.capacity(), 0);
    assert_eq!(ks.expiring.capacity(), 0);
    assert_eq!(ks.stats().used_bytes, 0);
}

#[test]
fn rename_enforces_max_memory_on_longer_destination_key() {
    let mut ks = Keyspace::with_config(ShardConfig {
        max_memory: Some(256),
        eviction_policy: EvictionPolicy::NoEviction,
        ..ShardConfig::default()
    });
    assert_eq!(
        ks.set("a".into(), Bytes::from("v"), None, SetCondition::Always),
        SetResult::Ok
    );
    let long_key = "b".repeat(512);
    assert_eq!(ks.rename("a", &long_key), Err(RenameError::OutOfMemory));
    assert!(ks.exists("a"));
    assert!(!ks.exists(&long_key));
    assert_memory_matches(&ks);
}

#[test]
fn expiring_memory_accounting_stays_exact_across_lifecycle() {
    let mut ks = Keyspace::new();
    ks.set(
        "k1".into(),
        Bytes::from("v1"),
        Some(Duration::from_secs(60)),
        SetCondition::Always,
    );
    assert_memory_matches(&ks);
    let with_ttl = ks.stats().used_bytes;
    assert_eq!(ks.memory_usage("k1"), Some(with_ttl));

    // PERSIST drops the expiry-set entry overhead.
    assert!(ks.persist("k1"));
    assert_memory_matches(&ks);
    let without_ttl = ks.stats().used_bytes;
    assert_eq!(with_ttl - without_ttl, memory::expiry_entry_size("k1"));

    // EXPIRE adds it back.
    assert!(ks.expire("k1", 60));
    assert_memory_matches(&ks);
    assert_eq!(ks.stats().used_bytes, with_ttl);

    // RENAME transfers expiry overhead to the new key length.
    ks.rename("k1", "longer_key_name").unwrap();
    assert_memory_matches(&ks);

    // COPY preserves expiry overhead on the destination.
    ks.copy("longer_key_name", "copy_dest", true).unwrap();
    assert_memory_matches(&ks);

    // Overwrite without TTL removes expiry overhead.
    ks.set(
        "copy_dest".into(),
        Bytes::from("v2"),
        None,
        SetCondition::Always,
    );
    assert_memory_matches(&ks);

    // Delete cleans everything back to zero.
    ks.del("longer_key_name");
    ks.del("copy_dest");
    assert_eq!(ks.stats().used_bytes, 0);
    assert_memory_matches(&ks);
}
