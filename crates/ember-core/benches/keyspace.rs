//! Micro-benchmarks for keyspace operations.
//!
//! Measures raw data structure performance without async channels or
//! network overhead. Run with `cargo bench -p emberkv-core -- keyspace`.

use std::hint::black_box;
use std::time::{Duration, Instant};

use bytes::Bytes;
use compact_str::CompactString;
use criterion::{criterion_group, criterion_main, BatchSize, BenchmarkId, Criterion};
use ember_core::keyspace::{Keyspace, SetCondition};
use ember_core::memory;
use ember_core::types::hash::HashValue;
use ember_core::types::sorted_set::{SortedSet, ZAddFlags};
use ember_core::types::Value;

const KEY_COUNT: usize = 10_000;

/// Builds a value of the given size filled with 'x'.
fn make_value(size: usize) -> Bytes {
    Bytes::from(vec![b'x'; size])
}

/// Pre-populates a keyspace with `KEY_COUNT` keys of the given value size.
fn populated_keyspace(value_size: usize) -> Keyspace {
    let mut ks = Keyspace::new();
    let value = make_value(value_size);
    for i in 0..KEY_COUNT {
        ks.set(
            format!("key:{i}"),
            value.clone(),
            None,
            SetCondition::Always,
        );
    }
    ks
}

fn bench_get(c: &mut Criterion) {
    let mut group = c.benchmark_group("keyspace_get");

    for size in [64, 256, 1024, 16384] {
        group.bench_with_input(
            BenchmarkId::from_parameter(format!("{size}B")),
            &size,
            |b, &size| {
                let mut ks = populated_keyspace(size);
                b.iter(|| {
                    let _ = black_box(ks.get("key:5000"));
                });
            },
        );
    }

    group.finish();
}

fn bench_set_overwrite(c: &mut Criterion) {
    let mut group = c.benchmark_group("keyspace_set_overwrite");

    for size in [64, 256, 1024, 16384] {
        group.bench_with_input(
            BenchmarkId::from_parameter(format!("{size}B")),
            &size,
            |b, &size| {
                let mut ks = Keyspace::new();
                let value = make_value(size);
                ks.set("key".into(), value.clone(), None, SetCondition::Always);
                b.iter(|| {
                    black_box(ks.set("key".into(), value.clone(), None, SetCondition::Always));
                });
            },
        );
    }

    group.finish();
}

fn bench_set_with_expiry(c: &mut Criterion) {
    let mut group = c.benchmark_group("keyspace_set_with_expiry");
    let value = make_value(64);
    let ttl = Some(Duration::from_secs(300));

    group.bench_function("64B_with_ttl", |b| {
        let mut ks = Keyspace::new();
        ks.set("key".into(), value.clone(), ttl, SetCondition::Always);
        b.iter(|| {
            black_box(ks.set("key".into(), value.clone(), ttl, SetCondition::Always));
        });
    });

    group.finish();
}

fn bench_mixed(c: &mut Criterion) {
    let value = make_value(64);

    c.bench_function("keyspace_mixed_50_50", |b| {
        let mut ks = populated_keyspace(64);
        let mut i = 0u64;
        b.iter(|| {
            let key = format!("key:{}", i % KEY_COUNT as u64);
            if i.is_multiple_of(2) {
                let _ = black_box(ks.get(&key));
            } else {
                black_box(ks.set(key, value.clone(), None, SetCondition::Always));
            }
            i += 1;
        });
    });
}

fn bench_entry_size(c: &mut Criterion) {
    let mut group = c.benchmark_group("memory_entry_size");

    let small_val = Value::String(make_value(64));
    let large_val = Value::String(make_value(16384));

    group.bench_function("64B_string", |b| {
        b.iter(|| black_box(memory::entry_size("key:12345", &small_val)));
    });

    group.bench_function("16KB_string", |b| {
        b.iter(|| black_box(memory::entry_size("key:12345", &large_val)));
    });

    group.finish();
}

/// Deterministic pseudo-random score spread across `[0, count)` so BlockList
/// insertions exercise realistic block splits instead of purely ascending appends.
#[inline]
fn deterministic_score(i: usize, count: usize) -> f64 {
    ((i.wrapping_mul(2_654_435_761)) % (count * 10)) as f64 / 10.0
}

fn populated_sorted_set(count: usize) -> (SortedSet, Vec<(String, f64)>) {
    let mut zset = SortedSet::new();
    let mut members = Vec::with_capacity(count);
    for i in 0..count {
        let member = format!("member:{i:06}");
        let score = deterministic_score(i, count);
        zset.add(&member, score);
        members.push((member, score));
    }
    (zset, members)
}

fn bench_sorted_set(c: &mut Criterion) {
    let mut group = c.benchmark_group("sorted_set");

    for (label, size) in [("1k", 1_000usize), ("10k", 10_000usize)] {
        let chunk = (size / 10).min(256);

        group.bench_with_input(BenchmarkId::new("zadd_insert", label), &size, |b, &size| {
            let (mut zset, _) = populated_sorted_set(size);
            let extras: Vec<(String, f64)> = (0..chunk)
                .map(|i| {
                    (
                        format!("new:{i:06}"),
                        deterministic_score(size + i, size.max(1)),
                    )
                })
                .collect();

            b.iter_custom(|iters| {
                let mut elapsed = Duration::ZERO;
                let mut remaining = iters as usize;
                while remaining > 0 {
                    let n = remaining.min(extras.len());
                    let start = Instant::now();
                    for (member, score) in &extras[..n] {
                        black_box(zset.add(member, *score));
                    }
                    elapsed += start.elapsed();
                    for (member, _) in &extras[..n] {
                        zset.remove(member);
                    }
                    remaining -= n;
                }
                elapsed
            });
        });

        group.bench_with_input(BenchmarkId::new("zadd_update", label), &size, |b, &size| {
            let (mut zset, members) = populated_sorted_set(size);
            let mut i = 0usize;
            b.iter(|| {
                let (ref member, base_score) = members[i % size];
                // Flip score across the range so each update repositions in BlockList.
                let next_score = if (i / size).is_multiple_of(2) {
                    size as f64 - base_score
                } else {
                    base_score
                };
                black_box(zset.add(member, next_score));
                i += 1;
            });
        });

        group.bench_with_input(BenchmarkId::new("zscore", label), &size, |b, &size| {
            let (zset, members) = populated_sorted_set(size);
            let mut i = 0usize;
            b.iter(|| {
                let (ref member, _) = members[i % size];
                black_box(zset.score(member));
                i += 1;
            });
        });

        group.bench_with_input(BenchmarkId::new("zrange_100", label), &size, |b, &size| {
            let (zset, _) = populated_sorted_set(size);
            let mid = (size / 2) as i64;
            b.iter(|| black_box(zset.range_by_rank(mid, mid + 99)));
        });

        group.bench_with_input(BenchmarkId::new("zrem", label), &size, |b, &size| {
            let (mut zset, members) = populated_sorted_set(size);
            let step = (size / chunk).max(1);
            let probes: Vec<(String, f64)> = (0..chunk)
                .map(|i| members[(i * step) % size].clone())
                .collect();

            b.iter_custom(|iters| {
                let mut elapsed = Duration::ZERO;
                let mut remaining = iters as usize;
                while remaining > 0 {
                    let n = remaining.min(probes.len());
                    let start = Instant::now();
                    for (member, _) in &probes[..n] {
                        black_box(zset.remove(member));
                    }
                    elapsed += start.elapsed();
                    for (member, score) in &probes[..n] {
                        zset.add(member, *score);
                    }
                    remaining -= n;
                }
                elapsed
            });
        });
    }

    group.finish();
}

fn populated_hash(field_count: usize, value_size: usize) -> (HashValue, Vec<CompactString>) {
    let mut hash = HashValue::default();
    let val = make_value(value_size);
    let mut fields = Vec::with_capacity(field_count);
    for i in 0..field_count {
        let field = CompactString::from(format!("field:{i:04}"));
        hash.insert(field.clone(), val.clone());
        fields.push(field);
    }
    (hash, fields)
}

fn bench_hash_value(c: &mut Criterion) {
    let mut group = c.benchmark_group("hash_value");
    let val = make_value(64);

    // Packed representation (<= 32 fields)
    group.bench_function("packed_16_hset_update", |b| {
        let (mut hash, fields) = populated_hash(16, 64);
        assert!(hash.is_packed());
        let mut i = 0usize;
        b.iter(|| {
            let field = fields[i % fields.len()].clone();
            black_box(hash.insert(field, val.clone()));
            i += 1;
        });
    });

    group.bench_function("packed_16_hget", |b| {
        let (hash, fields) = populated_hash(16, 64);
        assert!(hash.is_packed());
        let mut i = 0usize;
        b.iter(|| {
            black_box(hash.get_bytes(fields[i % fields.len()].as_str()));
            i += 1;
        });
    });

    group.bench_function("packed_16_hgetall", |b| {
        let (hash, _) = populated_hash(16, 64);
        assert!(hash.is_packed());
        b.iter(|| {
            let entries: Vec<(&str, Bytes)> = hash.iter_bytes().collect();
            black_box(entries);
        });
    });

    // Full representation (> 32 fields)
    group.bench_function("full_128_hset_update", |b| {
        let (mut hash, fields) = populated_hash(128, 64);
        assert!(!hash.is_packed());
        let mut i = 0usize;
        b.iter(|| {
            let field = fields[i % fields.len()].clone();
            black_box(hash.insert(field, val.clone()));
            i += 1;
        });
    });

    group.bench_function("full_128_hget", |b| {
        let (hash, fields) = populated_hash(128, 64);
        assert!(!hash.is_packed());
        let mut i = 0usize;
        b.iter(|| {
            black_box(hash.get_bytes(fields[i % fields.len()].as_str()));
            i += 1;
        });
    });

    group.bench_function("full_128_hgetall", |b| {
        let (hash, _) = populated_hash(128, 64);
        assert!(!hash.is_packed());
        b.iter(|| {
            let entries: Vec<(&str, Bytes)> = hash.iter_bytes().collect();
            black_box(entries);
        });
    });

    // Packed -> Full promotion at the 32 -> 33 field boundary
    group.bench_function("promote_packed_to_full", |b| {
        let (base, _) = populated_hash(32, 64);
        assert!(base.is_packed());
        let promote_field = CompactString::const_new("field:0032");
        b.iter_batched(
            || base.clone(),
            |mut hash| {
                black_box(hash.insert(promote_field.clone(), val.clone()));
                debug_assert!(!hash.is_packed());
                hash
            },
            BatchSize::SmallInput,
        );
    });

    group.finish();
}

fn bench_keyspace_mixed_and_expiry(c: &mut Criterion) {
    let value = make_value(64);

    let mut mixed_group = c.benchmark_group("keyspace_mixed");
    mixed_group.bench_function("multi_type", |b| {
        let mut ks = Keyspace::new();
        let str_keys: Vec<String> = (0..1_000).map(|i| format!("str:{i:04}")).collect();
        let packed_hash_keys: Vec<String> = (0..64).map(|i| format!("hpack:{i:03}")).collect();
        let full_hash_keys: Vec<String> = (0..64).map(|i| format!("hfull:{i:03}")).collect();
        let zset_keys: Vec<String> = (0..16).map(|i| format!("zset:{i:02}")).collect();

        let ttl = Some(Duration::from_secs(300));
        for (i, k) in str_keys.iter().enumerate() {
            let exp = if i.is_multiple_of(2) { ttl } else { None };
            ks.set(k.clone(), value.clone(), exp, SetCondition::Always);
        }

        let packed_fields: Vec<(String, Bytes)> = (0..16)
            .map(|i| (format!("f:{i:02}"), value.clone()))
            .collect();
        for k in &packed_hash_keys {
            ks.hset(k, &packed_fields).unwrap();
        }

        let full_fields: Vec<(String, Bytes)> = (0..48)
            .map(|i| (format!("f:{i:02}"), value.clone()))
            .collect();
        for k in &full_hash_keys {
            ks.hset(k, &full_fields).unwrap();
        }

        let zset_members: Vec<(f64, String)> = (0..256)
            .map(|i| (deterministic_score(i, 256), format!("m:{i:04}")))
            .collect();
        let flags = ZAddFlags::default();
        for k in &zset_keys {
            ks.zadd(k, &zset_members, &flags).unwrap();
        }

        let update_field = vec![("f:05".to_owned(), value.clone())];
        let mut i = 0usize;
        b.iter(|| {
            match i % 8 {
                0 | 1 => {
                    let _ = black_box(ks.get(&str_keys[i % str_keys.len()]));
                }
                2 => {
                    let k = str_keys[i % str_keys.len()].clone();
                    black_box(ks.set(k, value.clone(), None, SetCondition::Always));
                }
                3 => {
                    let _ =
                        black_box(ks.hget(&packed_hash_keys[i % packed_hash_keys.len()], "f:08"));
                }
                4 => {
                    let _ = black_box(ks.hget(&full_hash_keys[i % full_hash_keys.len()], "f:24"));
                }
                5 => {
                    let _ = black_box(
                        ks.hset(&packed_hash_keys[i % packed_hash_keys.len()], &update_field),
                    );
                }
                6 => {
                    let _ = black_box(ks.zscore(&zset_keys[i % zset_keys.len()], "m:0128"));
                }
                _ => {
                    black_box(ks.ttl(&str_keys[(i * 2) % str_keys.len()]));
                }
            }
            i += 1;
        });
    });
    mixed_group.finish();

    let mut expiry_group = c.benchmark_group("keyspace_expiry");

    expiry_group.bench_function("get_live_with_ttl", |b| {
        let mut ks = Keyspace::new();
        let ttl = Some(Duration::from_secs(300));
        let keys: Vec<String> = (0..KEY_COUNT).map(|i| format!("ttl:{i:05}")).collect();
        for k in &keys {
            ks.set(k.clone(), value.clone(), ttl, SetCondition::Always);
        }
        let mut i = 0usize;
        b.iter(|| {
            let _ = black_box(ks.get(&keys[i % keys.len()]));
            i += 1;
        });
    });

    expiry_group.bench_function("ttl_active", |b| {
        let mut ks = Keyspace::new();
        let ttl = Some(Duration::from_secs(300));
        let keys: Vec<String> = (0..KEY_COUNT).map(|i| format!("ttl:{i:05}")).collect();
        for k in &keys {
            ks.set(k.clone(), value.clone(), ttl, SetCondition::Always);
        }
        let mut i = 0usize;
        b.iter(|| {
            black_box(ks.ttl(&keys[i % keys.len()]));
            i += 1;
        });
    });

    expiry_group.bench_function("get_expired_lazy", |b| {
        const CHUNK: usize = 256;
        const RESET_AFTER_CHUNKS: usize = 32;
        let expired_keys: Vec<String> = (0..CHUNK).map(|i| format!("exp:{i:04}")).collect();
        let immediate = Some(Duration::ZERO);
        let make_bg = || {
            let mut ks = Keyspace::new();
            for i in 0..1_000 {
                ks.set(
                    format!("bg:{i:04}"),
                    value.clone(),
                    None,
                    SetCondition::Always,
                );
            }
            ks
        };
        let mut ks = make_bg();
        let mut chunks_since_reset = 0usize;

        b.iter_custom(|iters| {
            let mut elapsed = Duration::ZERO;
            let mut remaining = iters as usize;
            while remaining > 0 {
                if chunks_since_reset >= RESET_AFTER_CHUNKS {
                    // Reset periodically so the internal expired-notification queue
                    // stays bounded across long Criterion runs.
                    ks = make_bg();
                    chunks_since_reset = 0;
                }
                let n = remaining.min(CHUNK);
                for k in &expired_keys[..n] {
                    ks.set(k.clone(), value.clone(), immediate, SetCondition::Always);
                }
                let start = Instant::now();
                for k in &expired_keys[..n] {
                    let _ = black_box(ks.get(k));
                }
                elapsed += start.elapsed();
                chunks_since_reset += 1;
                remaining -= n;
            }
            elapsed
        });
    });

    expiry_group.finish();
}

criterion_group!(
    benches,
    bench_get,
    bench_set_overwrite,
    bench_set_with_expiry,
    bench_mixed,
    bench_entry_size,
    bench_sorted_set,
    bench_hash_value,
    bench_keyspace_mixed_and_expiry,
);
criterion_main!(benches);
