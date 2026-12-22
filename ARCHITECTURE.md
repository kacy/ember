# Architecture

This document covers how Ember is structured: which crates own each subsystem, how requests move through the server, and where the main engineering trade-offs sit.

For a user-facing overview and usage examples, start with [README.md](README.md).

## Table of contents

1. [Crate map](#crate-map)
2. [Request flow](#request-flow)
3. [Sharded engine](#sharded-engine)
4. [Keyspace and data types](#keyspace-and-data-types)
5. [Expiration, memory, and eviction](#expiration-memory-and-eviction)
6. [Protocol and connection handling](#protocol-and-connection-handling)
7. [Persistence and recovery](#persistence-and-recovery)
8. [Clustering and replication](#clustering-and-replication)
9. [Optional features](#optional-features)
10. [Background work](#background-work)

## Crate map

Ember is split into seven crates with strict boundaries between them:

| Crate | Role |
|---|---|
| `crates/ember-protocol` | RESP3 parsing, frame types, and command decoding |
| `crates/ember-core` | Sharded engine, keyspace, data types, memory tracking, expiration |
| `crates/ember-persistence` | AOF, snapshots, recovery, offline key rotation, and optional encryption at rest |
| `crates/ember-cluster` | Slot routing, gossip, config epochs, and migration state |
| `crates/ember-server` | TCP/TLS listeners, auth, ACLs, connection handlers, metrics, replication, cluster integration |
| `crates/ember-cli` | Interactive REPL, `doctor` health check, cluster management, and benchmark tool |
| `crates/ember-client` | Async RESP3 Rust client library with connection pooling, pipelining, pub/sub, and TLS |

`ember-core` knows nothing about sockets or RESP, and `ember-protocol` knows nothing about the keyspace.

## Request flow

A typical RESP request passes through six stages:

1. A connection handler reads bytes from TCP or TLS into a reusable buffer.
2. `ember-protocol` parses one or more RESP3 frames.
3. `ember-server` enforces authentication, ACL checks, command limits, pub/sub mode, and command dispatch.
4. `ember-core` routes the request to one shard, several shards, or all shards.
5. The shard updates its local keyspace, writes AOF records if needed, emits replication events, and returns a typed response.
6. The connection handler serializes that response into a RESP frame and writes it back to the client.

## Sharded engine

Source files: `crates/ember-core/src/engine.rs`, `crates/ember-core/src/shard/mod.rs`.

Ember runs a shared-nothing sharded engine:

- One shard owns one partition of the keyspace.
- Each shard executes requests serially.
- Hot-path operations take no locks inside a shard.
- Callers communicate with shards over bounded channels.

By default, `Engine::with_available_cores()` reads `std::thread::available_parallelism()` and creates one shard per logical CPU. `Engine::prepare()` supports thread-per-core deployment, where each OS thread runs a single-threaded Tokio runtime paired with one shard.

Single-key routing hashes the key's cluster hash tag (`ember_protocol::slots::extract_hash_tag`, called from `crates/ember-core/src/engine.rs`) with 64-bit FNV-1a, using a bitmask for power-of-two shard counts and 64-bit modulo otherwise. Hashing the tag places keys sharing a `{tag}` on the same shard so `RENAME`, `RENAMENX`, `COPY`, and single-shard transactions work on them. Deterministic hashing guarantees persistence recovery maps every key back to the same shard after a restart. Cluster slot routing sits in a separate layer above the engine and computes CRC16 over the same hash tag.

The engine exposes five routing primitives:

| Method | Use |
|---|---|
| `route()` | Single-key commands like `GET`, `SET`, `HGET`, and `ZADD` |
| `route_multi()` | Multi-key commands that fan out to several shards |
| `broadcast()` | Full fan-out commands like `DBSIZE`, `INFO`, and `FLUSHDB` |
| `send_to_shard()` | Direct shard access, mainly for shard-aware scans |
| `dispatch_to_shard()` / `dispatch_batch_to_shard()` | Non-blocking dispatch used by the connection layer |

Inside each shard, the event loop waits on four sources of work:

- Inbound requests from the engine
- Active expiry ticks
- Fsync ticks, which fsync the AOF under `appendfsync everysec`, retry failed AOF writes, and trigger auto-rekey background snapshots for encrypted AOFs
- Background snapshot events (`ReadyToFeed`, `WriterChannelClosed`, `Completed`) while a forkless point-in-time snapshot is in flight

Once the loop wakes up for a request, it drains as much queued work as is ready before returning to `select!`. For pipelined clients, draining in bursts avoids waking the task once per command. At the end of each burst, the shard writes all AOF records for that burst to the OS in a single call before sending any replies, so a process crash cannot lose an acknowledged write.

One layer up, the RESP connection handler groups pipelined commands by target shard and sends them through `dispatch_batch_to_shard()` whenever several commands in a pipeline hit the same shard. That keeps deep pipelines from consuming one channel slot per command.

## Keyspace and data types

Source files: `crates/ember-core/src/keyspace/`, `crates/ember-core/src/types/`.

Each shard owns a `Keyspace` backed by an `IndexMap<CompactString, Entry, ahash::RandomState>`. `IndexMap` gives fast hash lookups along with O(1) random sampling for active expiry and eviction, and backward cursor-stable `SCAN`.

An `Entry` holds three fields ordered for cache-line packing:

- `value` (`Value`)
- `expires_at_ms` (`u64`, monotonic expiry timestamp in milliseconds, or `NO_EXPIRY`)
- `last_access_secs` (`u32`, monotonic last access time in seconds for approximate LRU)

Each value type tracks its own byte count, so `Entry::value_size()` runs in O(1) without storing a separate cached size field on `Entry`.

`WATCH` support avoids placing a version counter on every key. `Keyspace` keeps a lazy side table of watched-key versions instead, so mutations pay nothing for version tracking unless a client is actively watching that key.

The `Value` enum covers core Redis-compatible data types plus optional feature-gated types:

| Type | Backing structure | Notes |
|---|---|---|
| string | `Bytes` | Cheap cloning and slicing |
| list | `ListValue` | `VecDeque<Bytes>` with running byte count for O(1) memory accounting |
| sorted set | boxed `SortedSet` | `BlockList` and `AHashMap` dual index sharing `Arc<str>` members; `TYPE` returns `zset` |
| hash | boxed `HashValue` | Packed byte buffer for small hashes, `IndexMap` once grown |
| set | boxed `SetValue` | `IndexSet<String, ahash::RandomState>` for O(1) random sampling and cursor-stable `SSCAN` |
| hyperloglog | boxed `HyperLogLog` | 14-bit precision (16,384 registers); sparse `Vec<u32>` promoting to a 12 KiB packed dense array; `TYPE` returns `hyperloglog` |
| vector | boxed `VectorSet` | Compiled when `--features vector` is enabled |
| proto | `{ type_name, data }` | Compiled when `--features protobuf` is enabled |

Small hashes (up to 32 fields) stay in a packed byte layout for cache locality and lower allocation overhead, then promote to an `IndexMap` once they grow for O(count) `HSCAN` and O(1) `HRANDFIELD`. HyperLogLog values follow a similar dual representation: they start as a sorted sparse `Vec<u32>` of non-zero `(register_index << 6) | value` entries (up to 1,024 entries, or 4 KiB) and promote automatically to a 12,288-byte packed dense array of 16,384 6-bit registers (4 registers per 3 bytes). Hashing uses deterministic MurmurHash64A (`0xadc83b19` seed), and each HyperLogLog caches its cardinality in an `AtomicU64` so repeated `PFCOUNT` calls run in O(1).

## Expiration, memory, and eviction

Source files: `crates/ember-core/src/expiry.rs`, `crates/ember-core/src/memory.rs`, `crates/ember-core/src/keyspace/mod.rs`.

Keys expire through two mechanisms. Lazy expiration checks a key's deadline on every access and deletes it on the spot if expired. Active expiration runs a periodic sampler on each shard that inspects a small random subset of expiring keys and deletes expired ones in the background.

Active expiration draws samples from a dedicated `ExpirySet` (`IndexSet<CompactString, ahash::RandomState>`) containing only keys that carry a TTL. Sampling in O(1) from that set finds expired keys even when most of the keyspace has no TTL, without maintaining a sorted timer heap.

Memory accounting is explicit. `MemoryTracker` updates a running byte estimate on every mutation, so normal requests never scan the keyspace. Because these numbers are structural estimates instead of exact allocator traces, Ember enforces an effective limit at 90% of `maxmemory` before evicting keys or rejecting writes.

The supported eviction policy is approximate `allkeys-lru`. When a shard crosses its effective memory limit, it samples a small set of keys and evicts the least recently accessed key in that sample. That bounds eviction work per write.

Large collections are freed off the shard thread. When dropping a value would block the shard, the shard sends it to a background drop thread to run its destructor asynchronously.

## Protocol and connection handling

Source files: `crates/ember-protocol/src/parse.rs`, `crates/ember-server/src/connection/`.

The RESP3 request parser (`parse_request`) scans flat command arrays in two passes using `memchr` and a stack-allocated span array. Incomplete frames allocate nothing, and parsed bulk values are copied out so stored keys never pin large network read buffers. The general frame parser (`parse_frame`) enforces hard limits on nesting depth, array length, and bulk string size to bound memory use on malformed input.

The sharded RESP handler in `crates/ember-server/src/connection/mod.rs` processes batches in five steps:

1. Parse all complete frames currently in the read buffer.
2. Prepare and dispatch each command.
3. Collect shard replies in input order.
4. Serialize all responses into a single output buffer.
5. Flush the buffer to the socket.

Because dispatch happens before awaiting replies, pipelined batches scale cleanly even when commands touch multiple shards.

Authentication runs before command execution and supports both `requirepass` passwords and ACL users with per-user command, key, and channel rules, using constant-time password checks.

Pub/sub uses a dedicated subscriber mode. Once a connection subscribes, the handler enters a loop multiplexing incoming channel messages (from a single 1,024-message bounded inbox per subscriber) and unsubscribe commands until the client leaves subscriber mode. `MONITOR` works similarly, subscribing to a broadcast stream of observed commands until disconnect.

TLS uses the exact same connection loop after the TLS handshake completes.

## Persistence and recovery

Source files: `crates/ember-persistence/src/aof/`, `crates/ember-persistence/src/snapshot.rs`, `crates/ember-persistence/src/recovery.rs`, `crates/ember-persistence/src/rotate.rs`, `crates/ember-core/src/shard/persistence.rs`.

Persistence is organized per shard: each shard owns one `.aof` file and one `.snap` file, so startup recovery runs across all shards in parallel.

AOF and snapshot files share a binary frame layout: a header carrying version and flags, followed by one frame per record or entry. Every frame stores its byte length twice (once normal and once bitwise-inverted), followed by the payload and a CRC32 checksum. During recovery, this layout distinguishes a torn final frame from a crash (which recovery truncates) from mid-file corruption (which halts startup). Snapshots record key expirations as absolute Unix timestamps in milliseconds, so keys whose TTL elapsed while the server was stopped are skipped on reload.

Both snapshots and AOF rewrites commit safely:

1. Write to a temporary file next to the target file.
2. Flush and fsync the temporary file.
3. Atomically rename it over the live file and fsync the parent directory.

A crash partway through leaves the last committed file intact.

### Forkless background snapshots and shutdown

`BGSAVE`, `BGREWRITEAOF`, periodic `--save-interval` saves, and encrypted AOF auto-rekey all use a non-blocking, forkless point-in-time snapshot per shard (`BgSaveState` in `crates/ember-core/src/shard/persistence.rs`). `BGSAVE` and `BGREWRITEAOF` return immediately once started, and a server-level `op_lock` serializes overlapping snapshot or rewrite operations so shards never collide on temporary files.

1. At snapshot start (`T0`), each shard inserts every live key into an `unemitted` `IndexSet`, snapshots registered protobuf schemas when AOF is active, and spawns a blocking writer on Tokio's blocking pool (`tokio::task::spawn_blocking`) behind a bounded 32-batch channel.
2. While the snapshot runs, pre-mutation copy-on-write capture checks every write, delete, rename, copy, or LRU eviction. If a modified key is still in `unemitted`, the shard removes it and captures its pre-mutation `SnapEntry` before applying the change (`FLUSHDB` captures all remaining unemitted keys first).
3. The shard's `select!` loop drains up to 256 unemitted keys (`BG_SAVE_CHUNK_SIZE`) whenever the bounded writer channel has room so live traffic stays responsive. Encoding, CRC32 framing, optional AES-256-GCM encryption, `sync_all`, atomic rename, and parent-directory fsync all run inside `spawn_blocking`.
4. The writer renames the temporary file over `shard-{id}.snap` only after receiving an explicit `SnapshotMsg::Finish` sentinel. If the shard drops the channel early on error or panic, the temp file guard deletes `.snap.tmp` and preserves the previous snapshot.
5. Writes arriving between `T0` and completion (`T1`) still append to the live AOF and are also buffered in `post_snapshot_aof`. When the writer finishes with a new 64-bit `snapshot_id`, the shard atomically resets the AOF to `[Checkpoint(snapshot_id), ...schema_records, ...post_snapshot_aof]`. If the server stops after committing the snapshot but before resetting the AOF, recovery detects that the old AOF checkpoint references an earlier snapshot and skips it instead of replaying stale writes.

On `SIGINT` or `SIGTERM`, `ember-server` runs a two-phase shutdown (`crates/ember-server/src/server.rs`). Phase 1 stops all listeners (RESP, TLS, and gRPC) and drains active connections up to a 5-second timeout. Phase 2 signals every shard (`shard_shutdown_tx`) to drain remaining queued requests, drive any active background snapshot to completion (`finish_on_shutdown`, sending `SnapshotMsg::Finish` and re-anchoring the AOF), and flush and fsync its AOF before worker runtimes exit.

Recovery reads files via `ember-persistence` and replays them into each shard's keyspace (`crates/ember-core/src/shard/persistence.rs`):

1. Load the snapshot if present, dropping keys whose expiry passed while the server was stopped.
2. Scan the entire AOF once without mutating state to locate the replay starting point and verify file integrity.
3. Replay AOF records through the shard's normal dispatch path so replayed mutations match live command behavior (HyperLogLog merges replay from `AofRecord::PfSetRegisters` so cross-shard merges recover identically).
4. Abort startup without modifying files if any file cannot be read (mid-file corruption, missing or wrong encryption key, or unsupported format version). Starting with partial state would risk overwriting good data on the next rewrite. A torn tail record at the end of an AOF is truncated safely and does not block startup.

Memory limits stay disabled during replay because every recovered key was already accepted before shutdown.

### Encryption at rest

When compiled with `--features encryption` and started with `--encryption-key-file`, Ember encrypts AOF records and snapshot entries with AES-256-GCM. A header flag identifies encrypted files (`crates/ember-persistence/src/frame.rs`).

Records are encrypted individually so incremental replay does not need to decrypt an entire file to read one entry. Each record uses a fresh random 12-byte nonce from `OsRng` stored inline as `[nonce: 12B][ciphertext][tag: 16B]`. Files are capped at `MAX_ENCRYPTED_FRAMES = 1 << 30` frames, with a soft rekey threshold at `REKEY_THRESHOLD_FRAMES = 1 << 29`, to keep AES-GCM random-nonce collision probability well below NIST SP 800-38D bounds (`crates/ember-persistence/src/encryption.rs`, `crates/ember-persistence/src/frame.rs`).

Each file header contains a random 16-byte salt. Records inside that file are encrypted with a per-file subkey derived from the master key and salt via HKDF-SHA256 bound to the file header (magic, version, flags, and for v7 shard-bound AOFs, the shard ID). Because no two files share a subkey, copying a record into another file or shard fails decryption. Each record also authenticates its 0-based frame index as AAD so records cannot be reordered, duplicated, or deleted from the middle. Before appending to an existing AOF, the writer counts the records already present.

When an encryption key is configured, Ember refuses plaintext persistence files so an attacker with write access to `data-dir` cannot downgrade storage to unencrypted files. Two forms of tampering remain outside per-record encryption's detection scope: truncating an AOF cleanly on a record boundary (indistinguishable from a crash mid-write) and replacing an entire file with an older file encrypted under the same key.

Offline key rotation (`ember-server --rotate-key --data-dir ... --encryption-key-file ... --new-encryption-key-file ...`, implemented in `crates/ember-persistence/src/rotate.rs`) re-encrypts all shard snapshots and AOFs in two phases while the server is stopped and `data-dir/.lock` is held:

1. Stage and verify: every `shard-*.snap` and `shard-*.aof` is decrypted and validated under the old key, re-encrypted with a fresh random salt under the new key into a sibling `*.rotate.tmp` file (preserving each snapshot's `snapshot_id` so AOF checkpoints remain valid, and upgrading legacy v6 encrypted AOFs to v7 shard-bound AOFs), fsynced, and read back end-to-end under the new key to confirm decryptability and entry counts. Any error removes all `*.rotate.tmp` files and leaves live files untouched.
2. Atomic swap: every verified `*.rotate.tmp` file is atomically renamed over its live target, followed by an fsync of `data-dir`.

## Clustering and replication

Source files: `crates/ember-cluster/src/`, `crates/ember-server/src/cluster/`, `crates/ember-server/src/replication.rs`.

The cluster layer runs on top of the local shard engine.

### Hash slots and routing

Cluster routing follows the Redis Cluster model: 16,384 hash slots, CRC16 slot calculation, `{...}` hash tags for co-locating related keys, and `MOVED` / `ASK` redirects during topology changes.

Cluster slot ownership and local shard ownership are separate layers. A request must first reach the node owning its hash slot; that node's local engine then routes it to the owning shard.

### Membership and topology changes

Membership and failure detection use SWIM-style gossip. Each primary owns its slots at a config epoch and announces them over gossip. When two nodes claim the same slot, the higher epoch wins, with ties broken by the higher node ID. A replica that wins a failover election claims its primary's slots at a new epoch. There is no external consensus group; normal reads and writes execute locally on the node owning the slot.

`GossipEngine` (`crates/ember-cluster/src/gossip/`) relays accepted `RoleChanged` and `SlotsChanged` updates epidemically through its bounded `DisseminationQueue` (piggybacked on outgoing `Ping` and `Ack` datagrams, capped at 40 KiB) and includes periodic anti-entropy reminders of the sender's local slot claim and `local_role` so peers converge after packet loss. It tracks `role_incarnations` separately from `MemberState::incarnation` so liveness `Alive` updates cannot mask pending `RoleChanged` anti-entropy at the same incarnation, stale `Welcome` entries cannot certify outdated roles, and empty `SlotsChanged` updates cannot flip a replica back to primary.

`crates/ember-server/src/cluster/` bridges `ember-cluster` and the running server, owning the local `ClusterState`, gossip engine, and migration manager.

### Replication

Replication streams primary mutations to replicas using the same snapshot and AOF record types used for local durability:

1. A replica connects and completes a mutual challenge-response handshake proving both sides hold the cluster secret.
2. The primary sends one in-memory snapshot per shard alongside each shard's current offset.
3. The replica loads the snapshots and acknowledges their offsets.
4. The primary streams incremental `AofRecord` updates, and the replica acknowledges them as it applies them.

Each record written by a shard gets the next per-shard offset. A shard collects its records across a burst of requests and sends them as one `ReplicationEvent` on a broadcast channel, locking the channel once per burst. For each connected replica, the primary copies events into a dedicated per-replica queue capped at 256 MiB; writes occurring during full sync buffer there until the replica finishes loading. A replica that falls past the queue limit is told to perform a fresh full sync. Replicas apply incoming records in batches, one message per shard. Acknowledged offsets drive `WAIT`, which counts a replica only after its full sync completes.

### Slot migration

Live resharding moves hash slots between nodes without taking the cluster offline. While a slot migrates, source and target nodes track migration state and direct clients with `ASK` redirects (or `TRYAGAIN` for multi-key commands split across both nodes). Once migration finishes, clients receive `MOVED` and update their slot maps.

## Optional features

Several subsystems are gated behind Cargo features so default builds stay small:

| Feature | Effect |
|---|---|
| `vector` | HNSW-backed vector similarity search and the `V*` command family |
| `protobuf` | Schema-validated protobuf storage and `PROTO.*` commands |
| `grpc` | Tonic gRPC service alongside the RESP listener |
| `encryption` | AES-256-GCM encryption at rest and offline `--rotate-key` |

All four features run through the main engine and shard loop:

- Vector commands route through `ShardRequest` and execute inside the normal shard loop.
- Protobuf values live in the same `Keyspace` as core types.
- The gRPC service translates RPC calls into the same engine operations as the RESP handler.

## Background work

Blocking and cleanup-heavy tasks run off the shard request path to keep command latency steady:

| Subsystem | Purpose |
|---|---|
| Drop thread | Frees large collections without stalling a shard |
| Background snapshot writers | Encode, encrypt, fsync, and commit per-shard snapshots inside `spawn_blocking` |
| Metrics and ops-rate tasks | Collect statistics for Prometheus `/metrics`, `/health`, and `instantaneous_ops_per_sec` |
| Keyspace notification task | Dispatches expired-key and write event broadcasts when enabled |
| Gossip and cluster tasks | Drive membership, state reconciliation, and failover elections |
| Replication server | Streams snapshots and incremental AOF records to replicas |

When tracing a bug through the codebase, the main entry points are:

- `crates/ember-server/src/connection/` for command parsing and dispatch
- `crates/ember-core/src/shard/mod.rs` for shard execution
- `crates/ember-core/src/keyspace/` for data structure behavior
- `crates/ember-persistence/src/` for durability, recovery, and key rotation
- `crates/ember-server/src/cluster/` and `crates/ember-cluster/src/` for clustering and replication
