# ember-persistence

durability layer for [ember](https://github.com/kacy/ember). handles append-only file logging, point-in-time snapshots, and crash recovery.

each shard gets its own persistence files (`shard-{id}.aof` and `shard-{id}.snap`), keeping the shared-nothing architecture all the way down to disk.

## what's in here

- `aof`: append-only file writer and reader. the writer batches records in memory and writes each burst in one call; a partial write is truncated back to the last complete record. fsync runs after every write, once per second, or on OS schedule.
- `snapshot`: point-in-time copy of one shard's keyspace, written to a `.tmp` file, fsynced, and renamed atomically so crashes leave the previous snapshot intact.
- `recovery`: startup sequence that loads the snapshot (skipping keys expired since it was written) and replays newer AOF records. unreadable or corrupt files stop startup without modifying disk; torn AOF tail frames from a crash are truncated cleanly.
- `frame`: shared file headers and record framing used by AOF and snapshot files.
- `encryption`: optional AES-256-GCM (`--features encryption`) with a 32-byte key file (raw bytes or 64 hex chars, Unix mode `0600` or stricter). each file derives its own subkey via HKDF-SHA256 from the master key, file header, and a random 16-byte salt, using random 12-byte `OsRng` nonces per frame (capped at `MAX_ENCRYPTED_FRAMES = 1 << 30`). when encryption is enabled, plaintext files are refused at startup.
- `format`: binary helpers for length-prefixed bytes, integers, floats, and CRC32 checksums.

## file formats

unencrypted files and v6 encrypted files start with `[magic: 4B][version=6: 1B][flags: 1B]` (followed by a 16-byte salt when encrypted). shard-bound encrypted AOF files use version 7: `[magic: 4B][version=7: 1B][flags=1: 1B][shard_id: 2B LE][salt: 16B]`. files in unsupported versions are refused.

records and snapshot entries are stored as frames:

```text
[len: 4B][!len: 4B][body][crc32 of body: 4B]
```

storing the inverted length lets recovery distinguish a last frame truncated by a crash (which it drops) from mid-file corruption (which stops startup). with encryption, each frame body is `[nonce: 12B][ciphertext][tag: 16B]` authenticated with its 0-based frame position as AAD.

**AOF** (`EAOF`): header followed by one frame per record (`SET`, `DEL`, `EXPIRE`, `PERSIST`, `PEXPIRE`, `INCR`, `DECR`, `INCRBY`, `DECRBY`, `APPEND`, `RENAME`, `COPY`, list/set/hash/zset/bitmap mutations, checkpoints, plus `V*` and `PROTO.*` records when compiled with those features).

**snapshot** (`ESNP`): `[header][shard_id: 2B][one frame per entry][empty frame][sealed trailer frame]`. each entry holds the key, a type-tagged value (string=0, list=1, sorted set=2, hash=3, set=4, protobuf=5, vector=6), and `expires_at_ms` (unix ms, or 0 for no expiry). the sealed trailer frame stores `[entry_count: 4B][crc32: 4B][shard_id: 2B][snapshot_id: 8B]`, and AOF checkpoint records reference the snapshot by its random 64-bit `snapshot_id`.

## usage

```rust
use ember_persistence::recovery::{recover_shard, Recover};

// the shard implements `Recover` with its keyspace, so recovered entries
// and replayed records go through the same code as live writes
let result = recover_shard(data_dir, shard_id, &mut keyspace)?;
```

## related crates

| crate | what it does |
|-------|-------------|
| [emberkv-core](../ember-core) | storage engine, keyspace, sharding |
| [ember-protocol](../ember-protocol) | RESP3 parsing and command dispatch |
| [ember-server](../ember-server) | TCP server and connection handling |
| [ember-cluster](../ember-cluster) | distributed coordination |
| [ember-client](../ember-client) | async Rust RESP3 client library |
| [emberkv-cli](../ember-cli) | interactive CLI client (REPL, cluster subcommands, benchmark) |
