# Architecture

This document covers how Ember is structured in Pith: which modules under `src/` own each subsystem, how requests move through the server, and where the main engineering trade-offs sit.

For a user-facing overview and usage examples, start with [README.md](README.md).

## Table of contents

1. [Module map](#module-map)
2. [Concurrency and memory safety](#concurrency-and-memory-safety)
3. [Request flow](#request-flow)
4. [Sharded engine](#sharded-engine)
5. [Keyspace and data types](#keyspace-and-data-types)
6. [Expiration, memory, and eviction](#expiration-memory-and-eviction)
7. [Protocol and connection handling](#protocol-and-connection-handling)
8. [Persistence and recovery](#persistence-and-recovery)
9. [Clustering and replication](#clustering-and-replication)
10. [Built-in extensions (vector, protobuf, gRPC)](#built-in-extensions-vector-protobuf-grpc)
11. [Background work](#background-work)

## Module map

Ember is a single Pith package (`pith.toml`, `root = "src/main.pith"`) organized into 29 production modules (~26.2k LOC) and 9 dedicated integration test modules (~2.5k LOC) with **zero `unsafe` blocks**:

| Module(s) | Role |
|---|---|
| `src/resp.pith`, `src/command.pith`, `src/slots.pith`, `src/glob.pith` | Zero-copy RESP3 parser/serializer, command decoder + `COMMAND_TABLE`, CRC16 hash slots & `{tag}` extraction, iterative glob matcher |
| `src/engine.pith`, `src/keyspace.pith`, `src/blocking.pith` | Sharded engine, per-shard Swiss-table keyspace, TTLs, approximate LRU, `WATCH` version tracking, blocking list/zset waiters |
| `src/list_val.pith`, `src/hash_val.pith`, `src/set_val.pith`, `src/zset.pith`, `src/bitmap.pith`, `src/hll.pith` | Core collection types: ring-buffer list, packed listpack/Swiss-table hash, Swiss-table set, dual-indexed `BlockList` + `Map` sorted set, SIMD bitmaps, sparse/dense HyperLogLog |
| `src/vector.pith`, `src/proto_store.pith` | Pure-Pith SIMD HNSW vector similarity index (`Float32Buffer`) and dynamic protobuf schema registry + field-level wire codec |
| `src/persistence.pith`, `src/persist_format.pith`, `src/crypto_store.pith` | Per-shard AOF v6/v7, snapshots, hardware CLMUL CRC32 framing, atomic commits, parallel recovery, HKDF + AES-256-GCM encryption at rest |
| `src/cluster.pith`, `src/replication.pith` | 16,384 hash slots, SWIM UDP gossip with HMAC-SHA256 auth, config epochs, failover elections, slot migration, replication v5 |
| `src/server.pith`, `src/server_cmds.pith`, `src/acl.pith`, `src/pubsub.pith`, `src/observability.pith` | TCP/TLS/mTLS listeners, connection pipeline loop, protected mode, ACLs (`ACL SAVE/LOAD/LOG`), bounded-inbox pub/sub, `SLOWLOG`, `MONITOR`, Prometheus `/metrics` & `/health` |
| `src/grpc_server.pith` | Native HTTP/2 gRPC server (`std.net.http2` + `std.protobuf`) implementing all 130 `ember.v1.EmberCache` RPCs and bidirectional streaming `Pipeline` |
| `src/main.pith`, `src/client.pith`, `src/cli_main.pith` | `ember-server` entrypoint (CLI flags, `EMBER_*` env vars, `--healthcheck`), reusable RESP3/TLS client, and `ember-cli` (REPL, `doctor`, `watch`, `cluster`, `benchmark`) |

## Concurrency and memory safety

Ember relies on Pith's compiler-checked memory and concurrency model:

- **Zero `unsafe`:** Every module under `src/` compiles with zero `unsafe` blocks and zero hand-written C bindings. File sync/locking, SIMD vector distance, hardware CRC32, AES-256-GCM, TLS 1.3, and HTTP/2 come from Pith's audited standard library.
- **Deterministic ARC:** Reference counts are inserted statically by the compiler, avoiding GC pause spikes. CI verifies zero refcount leaks (`PITH_CHECK_COUNTS=1`) and runs the entire test suite under `PITH_QUARANTINE=1` (poison-on-free use-after-free detector).
- **M:N green tasks + guarded locks:** Every client connection, gossip loop, replication stream, and background sweeper runs on lightweight M:N green tasks. Shared mutable state lives behind `guard` mutexes (`locked` / `holding`), and `pith lint` statically rejects unguarded shared globals (`E309`), blocking calls under locks (`E310`), lock-order inversions (`E311`), and reentrant locks (`E312`).

## Request flow

A typical RESP3 request passes through five stages:

1. A connection green task reads bytes from TCP or TLS into a reusable `ByteBuffer` (`tcp.read_into`) without per-read allocation.
2. `src/resp.pith` parses all complete frames currently in the read buffer using zero-copy span scanning.
3. For pipelined simple single-key `GET`/`SET` fast paths, the connection handler dispatches directly to the target shard (`get_into` / `set_raw`), writing the RESP reply straight into the connection's output `ByteBuffer` without constructing intermediate `Command` or `Frame` objects.
4. General commands decode via `src/command.pith`, pass authentication, ACL, protected-mode, and cluster slot checks, and execute through `src/engine.pith` against one shard, a subset of shards, or all shards.
5. The connection task flushes the serialized output `ByteBuffer` to the socket in a single `tcp.write_all_buffer` write.

## Sharded engine

Source file: [src/engine.pith](src/engine.pith).

Ember partitions the keyspace across `N` independent shards (default: `std.os.cpu_count()`):

- Each shard owns its own `Keyspace`, `AofWriter`, expiry state, and memory accounting behind its own shard lock.
- Single-key operations acquire only the owning shard's lock — there is no global keyspace lock on the hot path.
- Routing extracts any `{tag}` cluster hash tag (`src/slots.pith`) and hashes it with 64-bit FNV-1a (`bit_and` mask for powers of two, modulo otherwise). Co-locating `{tag}` keys on the same shard makes `RENAME`, `RENAMENX`, `COPY`, and single-shard `MULTI`/`EXEC` transactions atomic without cross-shard locking, and ensures restart recovery maps every key back to the same shard.
- Cluster slot routing sits above the local engine and computes CRC16 over the same `{tag}` slice.

Pipelined commands on a connection are grouped into shard batches where possible (`exec_pipeline`), amortizing shard lock acquisition across consecutive commands targeting the same shard while preserving strict reply order.

## Keyspace and data types

Source files: [src/keyspace.pith](src/keyspace.pith), `src/*_val.pith`, [src/zset.pith](src/zset.pith), [src/bitmap.pith](src/bitmap.pith), [src/hll.pith](src/hll.pith), [src/vector.pith](src/vector.pith), [src/proto_store.pith](src/proto_store.pith).

Each shard's `Keyspace` stores entries in Pith's Swiss-table `Map[Bytes, Entry]`, using native `Map.scan` for cursor-stable `SCAN` and `Map.random_key` for O(1) `RANDOMKEY`. `WATCH` uses a lazy side table of watched-key version counters so unwatched mutations pay zero overhead.

| Type | Backing structure | Notes |
|---|---|---|
| string | `Bytes` | Zero-copy slicing (`Bytes.slice`), direct `get_into` RESP serialization |
| list | `ListValue` | Circular ring-buffer deque with running byte count |
| sorted set | `SortedSet` | Dual-indexed `BlockList` (cache-friendly sorted blocks) + Swiss-table `Map` |
| hash | `HashValue` | Packed byte listpack for small hashes (<= 32 fields), promoting to Swiss-table `Map` |
| set | `SetValue` | Swiss-table `Map[Bytes, Bool]` with native `Map.scan` and `Map.random_key` |
| bitmap | `Bytes` + `src/bitmap.pith` | SIMD `std.bytes.popcount_range` and `bitop_{and,or,xor,not}` kernels |
| hyperloglog | `HyperLogLog` | 14-bit precision (16,384 registers); sparse `List[Int]` promoting to 12 KiB packed dense array, SIMD `max_u8_array` merges, cached cardinality |
| vector | `VectorSet` | Pure-Pith HNSW with `Float32Buffer` (AVX-512F / AVX2+FMA / SSE2 / NEON), generation-stamped visit marks, parallel binary heaps, direct layer-0 neighbors |
| proto | `ProtoValue` | Validated message `{ type_name, data }` backed by `ProtoRegistry` |

## Expiration, memory, and eviction

- **Lazy + active expiration:** Every lookup checks `expires_at_ms` and deletes expired keys immediately. A background green task periodically sweeps a small random sample of keys carrying TTLs from each shard's `expiry_keys` table so expired keys are reclaimed even without reads.
- **Explicit memory tracking:** Every mutation updates the shard's `used_bytes` counter in O(1). Because these are structural estimates rather than exact allocator telemetry, Ember enforces an effective limit at 90% of `--maxmemory` before evicting or returning `OOM`.
- **Approximate `allkeys-lru`:** Each shard maintains a compact zero-allocation `lru_keys` / `lru_entries` array for O(1) random sampling of 16 candidates under eviction pressure, evicting the oldest-accessed entry without heap allocations on the write hot path.

## Protocol and connection handling

Source files: [src/resp.pith](src/resp.pith), [src/command.pith](src/command.pith), [src/server.pith](src/server.pith), [src/acl.pith](src/acl.pith), [src/pubsub.pith](src/pubsub.pith).

- **Zero-copy RESP3 parser:** `parse_request` scans flat command arrays directly inside the connection's read `ByteBuffer` and records byte offsets without copying intermediate strings. Hard limits cap nesting depth, array length, key length (`512 KiB`), value length (`512 MiB`), and read buffer growth (`64 MiB`).
- **Connection loop:** Reads available bytes via `tcp.read_into`, processes all complete pipelined commands into a reusable output `ByteBuffer`, and writes once via `tcp.write_all_buffer`. TLS connections (`std.net.tls`) run the same command dispatch path after handshake completion.
- **Auth, ACLs, and protected mode:** Constant-time password comparison (`std.crypto.subtle`), per-user command/category/key/pub-sub channel ACL rules, bounded 128-entry `ACL LOG`, atomic `ACL SAVE` / live `ACL LOAD`, and protected mode rejecting remote unauthenticated traffic on public binds across RESP, gRPC, and metrics listeners.
- **Pub/sub and `MONITOR`:** Each subscriber owns a bounded 1,024-message channel inbox multiplexed with subscribe/unsubscribe commands. `UNSUBSCRIBE` stops delivery immediately, and `PSUBSCRIBE` validates channel rules against ACLs.

## Persistence and recovery

Source files: [src/persistence.pith](src/persistence.pith), [src/persist_format.pith](src/persist_format.pith), [src/crypto_store.pith](src/crypto_store.pith).

Persistence is organized per shard (`shard-{id}.aof` and `shard-{id}.snap` inside `--data-dir`), protected by an exclusive advisory lock (`FileStream.try_lock_exclusive` on `data-dir/.lock`) and a shard-count manifest so mismatched `--shards` restarts fail safely.

- **Binary framing (v6/v7):** Every record and snapshot entry is framed with a doubled length header (`len` and `bit_not(len)`) and a hardware CLMUL CRC32 checksum (`std.checksum.Crc32Hasher`). Torn tail frames from a crash are truncated cleanly on startup; mid-file corruption halts startup without modifying files.
- **Atomic commits:** Snapshots and AOF rewrites write to a sibling temp file, fsync via `sync_all`, atomically rename into place (`fs.write_bytes_atomic_mode`), and fsync the parent directory (`fs.sync_dir`).
- **Background snapshots (`BGSAVE`, `BGREWRITEAOF`, `--save-interval`):** Serialized across the server so shards never collide on temp files. AOF rewrites re-anchor the AOF with a `Checkpoint(snapshot_id)` and preserve concurrent writes arriving during snapshot serialization.
- **Encryption at rest (`--encryption-key-file`):** Always compiled in. Master keys are stored in `SecretBytes` (zeroized on drop) and verified for `0600` permissions on Unix. Each file derives an independent per-file subkey via HKDF-SHA256 bound to the file header (including shard ID for v7 encrypted AOFs), encrypts each frame with stateful `Aes256Gcm` using a fresh 12-byte CSPRNG nonce and the 0-based frame index as AAD, and refuses plaintext files when encryption is configured.

## Clustering and replication

Source files: [src/cluster.pith](src/cluster.pith), [src/replication.pith](src/replication.pith).

- **Hash slots and redirects:** 16,384 CRC16 slots with `{tag}` extraction, `MOVED` redirects for stable ownership, `ASK` redirects during live migration (`MIGRATE` / `RESTORE` / `ASKING`), and `TRYAGAIN` for multi-key commands straddling a migrating slot.
- **SWIM gossip:** UDP gossip bus (`port + cluster-port-offset`) with HMAC-SHA256 message signing (`hmac.sha256_secret`), 30-second replay window, epidemic `RoleChanged` / `SlotsChanged` dissemination, config epochs, and replica failover elections ranked by replication offset with primary-majority quorum checks.
- **Replication v5:** Mutual HMAC challenge-response handshake, per-shard chunked full-sync snapshot streaming followed by incremental `AofRecord` streaming, offset acknowledgements driving `WAIT`, and automatic full resync if a replica falls past its send buffer.

## Built-in extensions (vector, protobuf, gRPC)

Unlike earlier Rust builds that gated these behind Cargo feature flags, all three are compiled into every `ember-server` binary:

- **Vector similarity (`src/vector.pith`):** Exact scan up to 128 vectors, transitioning to a multi-layer HNSW graph (`M`, `ef_construction`, `COSINE` / `L2` / `IP`). Embeddings live in packed 32-bit `Float32Buffer`s scored with runtime-dispatched AVX-512F / AVX2+FMA / SSE2 / NEON kernels. Search uses generation-stamped visit marks, parallel min/max binary heaps, and direct layer-0 neighbor arrays with zero heap tuple boxing.
- **Protobuf storage (`src/proto_store.pith`):** Enabled at runtime with `--protobuf`. Parses `FileDescriptorSet` binaries (`PROTO.REGISTER`), validates incoming wire payloads against registered schemas, and executes `PROTO.GETFIELD` / `PROTO.SETFIELD` / `PROTO.DELFIELD` / `PROTO.FIND` directly on the server.
- **Native HTTP/2 gRPC (`src/grpc_server.pith`):** Enabled at runtime with `--grpc-port 6380`. Built on `std.net.http2` and `std.protobuf`, implementing all 130 `ember.v1.EmberCache` RPCs, bidirectional streaming `Pipeline`, `Subscribe` server streaming, and sharing the exact same engine, ACLs, protected mode, and TLS certificates as the RESP listener.

## Background work

- **Active expiry task:** Periodically samples expiring keys per shard and deletes expired entries.
- **AOF fsync & periodic snapshot tasks:** Flush `everysec` AOFs via `sync_data` and trigger `--save-interval` snapshots.
- **Observability HTTP server (`--metrics-port`):** Serves Prometheus `/metrics` and JSON `/health` endpoints.
- **Cluster gossip & replication tasks:** Drive SWIM probes, failover timers, and primary/replica streaming connections.

When tracing a bug through the codebase, the main entry points are:

- `src/server.pith` and `src/server_cmds.pith` for connection handling and command dispatch
- `src/engine.pith` and `src/keyspace.pith` for shard routing and data structure behavior
- `src/persistence.pith`, `src/persist_format.pith`, and `src/crypto_store.pith` for durability, recovery, and encryption
- `src/cluster.pith` and `src/replication.pith` for clustering and replication
- `src/grpc_server.pith` for gRPC RPC handling
