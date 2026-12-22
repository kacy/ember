# ember-persistence

Durability layer for [Ember](https://github.com/kacy/ember), covering append-only file logging, point-in-time snapshots, crash recovery, and optional at-rest encryption.

Each shard writes its own persistence files (`shard-{id}.aof` and `shard-{id}.snap`), keeping the shared-nothing layout intact on disk.

## Modules

- `aof`: append-only file writer and reader. The writer batches records in memory and writes each burst in one call; a partial write is truncated back to the last complete record. Fsync runs after every write, once per second, or on the OS schedule.
- `snapshot`: point-in-time copy of one shard's keyspace, written to a `.tmp` file, fsynced, and renamed atomically so a crash leaves the previous snapshot intact.
- `recovery`: startup sequence that loads the snapshot (skipping keys expired since it was written) and replays newer AOF records. Unreadable or corrupt files halt startup without modifying disk; torn AOF tail frames from a crash are truncated cleanly.
- `frame`: shared file headers and record framing used by AOF and snapshot files.
- `encryption`: optional AES-256-GCM (`--features encryption`) using a 32-byte key file (raw bytes or 64 hex characters, Unix mode `0600` or stricter). Each file derives its own subkey via HKDF-SHA256 from the master key, file header, and a random 16-byte salt, with random 12-byte `OsRng` nonces per frame (capped at `MAX_ENCRYPTED_FRAMES = 1 << 30`). When encryption is enabled, plaintext files are refused at startup.
- `rotate`: offline two-phase key rotation (`--features encryption`) that decrypts and validates every shard file under the old key, stages and verifies re-encrypted `.rotate.tmp` copies under the new key (upgrading legacy v6 encrypted AOFs to v7), and swaps them atomically.
- `manifest`: shard-count manifest (`shards`) verified during recovery and key rotation.
- `format`: binary helpers for length-prefixed bytes, integers, floats, HyperLogLog register blobs, and CRC32 checksums.

## File formats

Unencrypted files and v6 encrypted files start with `[magic: 4B][version=6: 1B][flags: 1B]`, followed by a 16-byte salt when encrypted. Shard-bound encrypted AOF files use version 7: `[magic: 4B][version=7: 1B][flags=1: 1B][shard_id: 2B LE][salt: 16B]`. Files with unsupported versions are refused.

Records and snapshot entries are stored as frames:

```text
[len: 4B][!len: 4B][body][crc32 of body: 4B]
```

Storing the inverted length lets recovery tell a crash-truncated tail frame (which it drops) apart from mid-file corruption (which stops startup). When encryption is enabled, each frame body is `[nonce: 12B][ciphertext][tag: 16B]`, authenticated with its 0-based frame position as AAD.

### AOF (`EAOF`)

Header followed by one frame per record: `SET`, `DEL`, `EXPIRE`, `PERSIST`, `PEXPIRE`, `PEXPIREAT`, `INCR`, `DECR`, `INCRBY`, `DECRBY`, `APPEND`, `SETRANGE`, `RENAME`, `COPY`, `RESTORE`, `FLUSHALL`, list, set, hash, sorted set, and bitmap mutations, HyperLogLog records (`PfAdd` and `PfSetRegisters`), and snapshot checkpoints, plus `V*` and `PROTO.*` records when compiled with those features.

### Snapshot (`ESNP`)

Layout: `[header][shard_id: 2B][one frame per entry][empty frame][sealed trailer frame]`. Each entry holds the key, a type-tagged value (`0` = string, `1` = list, `2` = sorted set, `3` = hash, `4` = set, `5` = protobuf, `6` = vector, `7` = HyperLogLog (`TYPE_HYPERLOGLOG = 7`, storing the 12,288-byte packed dense registers)), and `expires_at_ms` (Unix milliseconds, or `0` for no expiry). The sealed trailer frame stores `[entry_count: 4B][crc32: 4B][shard_id: 2B][snapshot_id: 8B]`, and AOF checkpoint records reference the snapshot by its random 64-bit `snapshot_id`.

## Usage

```rust
use ember_persistence::recovery::{recover_shard, Recover};

// the shard implements `Recover` with its keyspace, so recovered entries
// and replayed records go through the same code path as live writes
let result = recover_shard(data_dir, shard_id, &mut keyspace)?;
```

## Related crates

| Crate | Description |
|-------|-------------|
| [emberkv-core](https://github.com/kacy/ember/blob/main/crates/ember-core/README.md) | Storage engine, keyspace, sharding |
| [ember-protocol](https://github.com/kacy/ember/blob/main/crates/ember-protocol/README.md) | RESP3 parsing and command dispatch |
| [ember-server](https://github.com/kacy/ember/blob/main/crates/ember-server/README.md) | TCP server and connection handling |
| [ember-cluster](https://github.com/kacy/ember/blob/main/crates/ember-cluster/README.md) | Distributed coordination |
| [ember-client](https://github.com/kacy/ember/blob/main/crates/ember-client/README.md) | Async Rust RESP3 client library |
| [emberkv-cli](https://github.com/kacy/ember/blob/main/crates/ember-cli/README.md) | Interactive CLI client (REPL, `doctor`, cluster subcommands, benchmark) |
