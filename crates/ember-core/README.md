# emberkv-core

the storage engine for [ember](https://github.com/kacy/ember). owns the keyspace, data types, sharding, expiration, and memory management.

each shard runs independently on its own partition of keys with no cross-thread synchronization on the hot path.

## what's in here

- `engine`: routes requests to shards by hashing the key's `{tag}` hash tag with 64-bit FNV-1a; supports single-key, multi-key, and broadcast operations
- `shard`: single-threaded event loop per partition handling command dispatch, AOF recording, active expiry ticks, fsync ticks, blocking list and sorted-set waiters, and non-blocking forkless point-in-time background snapshots (`BgSaveState`: pre-mutation CoW capture, 256-key chunked draining to a `spawn_blocking` writer with a `SnapshotMsg::Finish` sentinel, `post_snapshot_aof` delta replay, and clean completion on shutdown via `run_prepared_until`)
- `keyspace`: `IndexMap`-backed key-value store with O(1) random sampling, TTL tracking via `ExpirySet`, approximate LRU eviction, and lazy `WATCH` version tracking
- `types`: `Value` enum with `String(Bytes)`, `List(ListValue)` (`VecDeque<Bytes>` + running byte count), `SortedSet(Box<SortedSet>)` (`BlockList` + `AHashMap` dual index sharing `Arc<str>` members), `Hash(Box<HashValue>)` (packed bytes for small hashes promoting to `IndexMap`), `Set(Box<SetValue>)` (`IndexSet`), plus optional `Vector(Box<VectorSet>)` (`--features vector`) and `Proto { type_name, data }` (`--features protobuf`)
- `memory`: per-shard memory tracking and O(1) entry size estimation
- `expiry`: lazy (on access) and active (background sampling) TTL expiration

## key types

```rust
use ember_core::{Engine, EngineConfig, ShardRequest, ShardResponse};

// create a 4-shard engine
let engine = Engine::new(4);

// route a GET to the correct shard
let response = engine.route("mykey", ShardRequest::Get {
    key: "mykey".into(),
}).await?;
```

## related crates

| crate | what it does |
|-------|-------------|
| [ember-protocol](../ember-protocol) | RESP3 parsing and command dispatch |
| [ember-persistence](../ember-persistence) | AOF, snapshots, and crash recovery |
| [ember-server](../ember-server) | TCP server and connection handling |
| [ember-cluster](../ember-cluster) | distributed coordination |
| [ember-client](../ember-client) | async Rust RESP3 client library |
| [emberkv-cli](../ember-cli) | interactive CLI client (REPL, cluster subcommands, benchmark) |
