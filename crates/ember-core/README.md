# emberkv-core

Storage engine for [Ember](https://github.com/kacy/ember), covering the keyspace, data types, sharding, expiration, and memory accounting. Each shard runs on its own partition of keys with no cross-thread synchronization on the hot path. The Cargo package is `emberkv-core`, and the Rust library crate name is `ember_core`.

## Modules

- `engine`: routes requests to shards by hashing the key's `{tag}` hash tag with 64-bit FNV-1a, supporting single-key, multi-key, and broadcast operations.
- `shard`: single-threaded event loop per partition for command dispatch, AOF recording, active expiry and fsync ticks, blocking list and sorted-set waiters, and forkless point-in-time background snapshots. During `BGSAVE`, `BgSaveState` captures pre-mutation copies via copy-on-write, drains 256-key chunks to a `spawn_blocking` writer terminated by `SnapshotMsg::Finish`, replays `post_snapshot_aof` deltas, and finishes cleanly on shutdown via `run_prepared_until`.
- `keyspace`: `IndexMap`-backed key-value store with O(1) random sampling, TTL tracking via `ExpirySet`, approximate LRU eviction, and lazy `WATCH` version tracking.
- `types`: `Value` enum with `String(Bytes)`, `List(ListValue)` (`VecDeque<Bytes>` plus a running byte count), `SortedSet(Box<SortedSet>)` (`BlockList` and `AHashMap` dual index sharing `Arc<str>` members), `Hash(Box<HashValue>)` (packed byte buffer for small hashes that promotes to `IndexMap`), `Set(Box<SetValue>)` (`IndexSet`), `HyperLogLog(Box<HyperLogLog>)` (14-bit precision, 16,384 registers, sparse `Vec<u32>` promoting to a packed 12 KiB dense array past 1,024 non-zero registers, cached `AtomicU64` cardinality, deterministic MurmurHash64A hashing), plus optional `Vector(Box<VectorSet>)` (`--features vector`) and `Proto { type_name, data }` (`--features protobuf`).
- `memory`: per-shard memory tracking and O(1) entry size estimation.
- `expiry`: lazy (on access) and active (background sampling) TTL expiration.

## Usage

```rust
use ember_core::{Engine, ShardRequest};

// create a 4-shard engine
let engine = Engine::new(4);

// route a GET to the owning shard
let response = engine.route("mykey", ShardRequest::Get {
    key: "mykey".into(),
}).await?;
```

## Related crates

| Crate | Description |
|-------|-------------|
| [ember-protocol](https://github.com/kacy/ember/blob/main/crates/ember-protocol/README.md) | RESP3 parsing and command dispatch |
| [ember-persistence](https://github.com/kacy/ember/blob/main/crates/ember-persistence/README.md) | AOF, snapshots, and crash recovery |
| [ember-server](https://github.com/kacy/ember/blob/main/crates/ember-server/README.md) | TCP server and connection handling |
| [ember-cluster](https://github.com/kacy/ember/blob/main/crates/ember-cluster/README.md) | Distributed coordination |
| [ember-client](https://github.com/kacy/ember/blob/main/crates/ember-client/README.md) | Async Rust RESP3 client library |
| [emberkv-cli](https://github.com/kacy/ember/blob/main/crates/ember-cli/README.md) | Interactive CLI client (REPL, `doctor`, cluster subcommands, benchmark) |
