# architecture

this doc explains how ember is put together today: which crates own which parts of the system, how requests move through the server, and where the main trade-offs live.

if you only need the user-facing overview, start with the [readme](README.md).

## table of contents

1. [crate map](#crate-map)
2. [request flow](#request-flow)
3. [sharded engine](#sharded-engine)
4. [keyspace and data types](#keyspace-and-data-types)
5. [expiration, memory, and eviction](#expiration-memory-and-eviction)
6. [protocol and connection handling](#protocol-and-connection-handling)
7. [persistence and recovery](#persistence-and-recovery)
8. [clustering and replication](#clustering-and-replication)
9. [optional features](#optional-features)
10. [background work](#background-work)

## crate map

ember is split into a few crates with fairly clear boundaries:

| crate | role |
|---|---|
| `crates/ember-protocol` | RESP3 parsing, frame types, and command decoding |
| `crates/ember-core` | sharded engine, keyspace, data types, memory tracking, expiration |
| `crates/ember-persistence` | AOF, snapshots, recovery, and optional encryption-at-rest support |
| `crates/ember-cluster` | slot routing, gossip, config epochs, migration machinery |
| `crates/ember-server` | TCP/TLS listeners, auth, ACL, connection handlers, metrics, replication, cluster integration |
| `crates/ember-cli` | interactive client, `doctor` health check, cluster management, and benchmark tool |
| `crates/ember-client` | async RESP3 Rust client library with connection pooling, pipelining, pub/sub, and TLS |

the split is intentional: `ember-core` does not know about sockets or RESP, and `ember-protocol` does not know about the keyspace.

## request flow

the common RESP path looks like this:

1. a connection handler reads bytes from TCP or TLS into a reusable buffer.
2. `ember-protocol` parses one or more RESP3 frames.
3. `ember-server` handles auth, ACL checks, command limits, pub/sub mode, and command dispatch.
4. `ember-core` routes the request to one shard, many shards, or all shards.
5. the shard updates its local keyspace, writes AOF records if needed, emits replication events, and returns a typed response.
6. the connection handler turns that response back into a RESP frame and writes it out.

## sharded engine

**main code:** `crates/ember-core/src/engine.rs`, `crates/ember-core/src/shard/mod.rs`

ember's default execution model is shared-nothing sharding:

- one shard owns one partition of the keyspace
- each shard processes requests serially
- the hot path does not take locks inside the shard
- callers talk to shards through bounded channels

by default, `Engine::with_available_cores()` uses `std::thread::available_parallelism()` and creates one shard per logical CPU. `Engine::prepare()` exists for thread-per-core deployment where each OS thread runs its own single-threaded Tokio runtime and one shard.

single-key routing hashes the key's cluster hash tag (`ember_protocol::slots::extract_hash_tag`, in `crates/ember-core/src/engine.rs`) with 64-bit FNV-1a, using a bitmask for power-of-two shard counts and 64-bit modulo otherwise. hashing the tag puts keys that share a `{tag}` on the same shard (so `RENAME`, `COPY`, and single-shard transactions work on them), and deterministic hashing ensures persistence recovery maps every key back to the same shard after restart. cluster slot routing is a separate layer that uses CRC16 over the same hash tag.

the engine exposes a small set of routing primitives:

| method | use |
|---|---|
| `route()` | single-key commands like `GET`, `SET`, `HGET`, `ZADD` |
| `route_multi()` | multi-key commands that dispatch to several shards |
| `broadcast()` | fan-out commands like `DBSIZE`, `INFO`, or `FLUSHDB` |
| `send_to_shard()` | direct shard access, mainly for shard-aware scans |
| `dispatch_to_shard()` / `dispatch_batch_to_shard()` | non-blocking dispatch used by the connection layer |

inside each shard, the main loop waits on four kinds of work:

- inbound requests from the engine
- active expiry ticks
- fsync ticks, which fsync the AOF under `appendfsync everysec`, retry a failed AOF write, and trigger auto-rekey background snapshots for encrypted AOFs
- background snapshot events (`ReadyToFeed`, `WriterChannelClosed`, `Completed`) while a forkless point-in-time snapshot is running

after the loop wakes up for a request, it drains as much queued work as it can before going back to `select!`. that is a simple optimization, but it matters a lot for pipelined clients. at the end of each burst the shard writes the burst's AOF records to the OS in one call, then sends the replies it held, so a process crash can't lose a write that was acknowledged.

the other important optimization lives one layer up: the RESP connection handler groups commands by target shard and uses `dispatch_batch_to_shard()` when several commands in the same pipeline hit the same shard. that keeps deep pipelines from burning one channel slot per command.

## keyspace and data types

**main code:** `crates/ember-core/src/keyspace/`, `crates/ember-core/src/types/`

each shard owns a `Keyspace`, backed by an `IndexMap<CompactString, Entry, ahash::RandomState>`. using `IndexMap` keeps hash lookups fast while enabling O(1) random sampling for active expiry/eviction and backward cursor-stable `SCAN`.

an `Entry` stores three fields (ordered for cache-line packing):

- `value` (`Value`)
- `expires_at_ms` (`u64`, monotonic expiry timestamp in milliseconds, or `NO_EXPIRY`)
- `last_access_secs` (`u32`, monotonic last access time in seconds for approximate LRU)

each value type tracks its own byte count, so `Entry::value_size()` runs in O(1) without storing a separate cached size field on `Entry`.

WATCH support does not store a version counter on every key. instead, `Keyspace` keeps a lazy side table of watched-key versions. if nobody has watched a key, mutations do not pay for version tracking.

the value enum covers the Redis-style core types plus optional feature-gated ones:

| type | backing structure | notes |
|---|---|---|
| string | `Bytes` | cheap cloning and slicing |
| list | `ListValue` | `VecDeque<Bytes>` with running byte count for O(1) memory accounting |
| sorted set | boxed `SortedSet` | `BlockList` + `AHashMap` dual index sharing `Arc<str>` members, exposed as `zset` |
| hash | boxed `HashValue` | packed representation for small hashes, `IndexMap` for larger ones |
| set | boxed `SetValue` | `IndexSet<String, ahash::RandomState>` for O(1) random sampling and cursor-stable `SSCAN` |
| vector | boxed `VectorSet` | only when `--features vector` is enabled |
| proto | `{ type_name, data }` | only when `--features protobuf` is enabled |

the hash implementation is worth calling out. small hashes stay in a compact packed layout for better locality and lower overhead, then promote to an `IndexMap` once they grow (giving O(count) `HSCAN` and O(1) `HRANDFIELD`). that keeps common cases like user-profile style hashes cheap.

## expiration, memory, and eviction

**main code:** `crates/ember-core/src/expiry.rs`, `crates/ember-core/src/memory.rs`, `crates/ember-core/src/keyspace/mod.rs`

expiration happens in two ways:

- **lazy expiration**: any access checks whether the key has expired and removes it on the spot
- **active expiration**: every shard runs a periodic sampler that checks a small random set of keys and deletes expired ones in the background

the active expiry code uses random sampling from a dedicated `ExpirySet` (`IndexSet<CompactString, ahash::RandomState>`) of keys that have a TTL. sampling from that set in O(1) finds expired keys even when most keys in the shard have no TTL, without maintaining a sorted timer heap.

memory accounting is explicit. `MemoryTracker` updates on every mutation and keeps a running total of estimated bytes used by the shard. there is no full keyspace scan in the normal path.

the memory numbers are estimates, not allocator-trace precision. to keep that safe, ember applies a 90% safety margin to configured memory limits before it starts rejecting writes or evicting keys.

the only eviction policy today is approximate `allkeys-lru`. when a shard is over its effective limit, it samples a small number of keys and evicts the least recently accessed one from that sample. this keeps eviction cost predictable.

large collections are also freed lazily. if dropping a value would be expensive, the shard hands it to a background drop thread instead of doing destructor work inline.

## protocol and connection handling

**main code:** `crates/ember-protocol/src/parse.rs`, `crates/ember-server/src/connection/`

the RESP3 request parser (`parse_request`) scans flat command arrays in two passes using `memchr` and a stack span array, so incomplete frames allocate nothing and parsed bulk values are copied out rather than pinning large read buffers in the keyspace. the general frame parser (`parse_frame`) enforces hard limits on nesting depth, array size, and bulk string size so malformed input cannot force absurd allocations.

the sharded RESP handler in `crates/ember-server/src/connection/mod.rs` follows a two-phase pattern:

1. parse as many complete frames as are available
2. prepare and dispatch each command
3. collect shard replies in input order
4. serialize all responses into one output buffer
5. flush

that is why pipelining scales well even when a batch touches several shards.

authentication is handled before full command execution. ember supports:

- `requirepass` style password auth
- ACL-backed auth with per-user permissions
- constant-time password comparisons on the hot paths that matter

pub/sub is handled in a dedicated subscriber mode. once a connection subscribes, the handler parks in a loop that multiplexes incoming subscription messages and unsubscribe commands until the connection leaves subscriber mode.

monitor mode is similar: the connection subscribes to a broadcast stream of observed commands and stays there until disconnect.

TLS is not a separate server architecture. it uses the same connection machinery after the TLS handshake.

## persistence and recovery

**main code:** `crates/ember-persistence/src/aof/`, `crates/ember-persistence/src/snapshot.rs`, `crates/ember-persistence/src/recovery.rs`, `crates/ember-persistence/src/rotate.rs`, `crates/ember-core/src/shard/persistence.rs`

persistence is per-shard:

- each shard has its own AOF file
- each shard has its own snapshot file
- recovery can run shard-by-shard in parallel

the AOF and snapshot files share one layout: a header with a version and flags, then one frame per record or entry. a frame holds its length twice, the second time inverted, then the body and a CRC32 of the body. that lets recovery tell a last frame cut short by a crash, which it drops, from damage elsewhere, which stops the start. snapshots store each key's expiry as a unix time, so a snapshot restored later doesn't bring back keys that expired in between.

both snapshot writes and AOF rewrites use the usual safe pattern:

1. write a temporary file next to the real one
2. flush and fsync it
3. atomically rename it into place and fsync the parent directory

that way a crash during the write does not corrupt the last good file.

### forkless background snapshots and shutdown

`BGSAVE`, `BGREWRITEAOF`, periodic `--save-interval` saves, and encrypted AOF auto-rekey all run a non-blocking, forkless point-in-time snapshot per shard (`BgSaveState` in `crates/ember-core/src/shard/persistence.rs`). `BGSAVE` and `BGREWRITEAOF` return immediately once started; a server-level `op_lock` serializes complementary operations so shards never collide on temporary files.

1. at snapshot start (`T0`), each shard inserts every currently live key into an `unemitted` `IndexSet`, snapshots any registered protobuf schemas when AOF is active, and spawns a blocking writer on Tokio's blocking pool (`tokio::task::spawn_blocking`) behind a bounded 32-batch channel.
2. while the snapshot is active, pre-mutation copy-on-write capture checks every write, delete, rename, copy, or LRU eviction: if a touched key is still in `unemitted`, the shard removes it and captures its pre-mutation `SnapEntry` before mutating the keyspace (`FLUSHDB` captures all remaining unemitted keys first).
3. the shard's `select!` loop drains up to 256 unemitted keys (`BG_SAVE_CHUNK_SIZE`) whenever the bounded writer channel has capacity, keeping live commands responsive. encoding, CRC32 framing, optional AES-256-GCM encryption, `sync_all`, atomic rename, and parent-directory fsync all execute inside `spawn_blocking`.
4. the writer commits the rename over `shard-{id}.snap` only after receiving an explicit `SnapshotMsg::Finish` sentinel. if the shard drops the channel early on error or panic, the temporary file guard deletes `.snap.tmp` and leaves the previous snapshot intact.
5. writes arriving between `T0` and completion (`T1`) still append to the live AOF and are buffered in `post_snapshot_aof`. once the writer finishes with a new 64-bit `snapshot_id`, the shard atomically resets the AOF to `[Checkpoint(snapshot_id), ...schema_records, ...post_snapshot_aof]`. if the server stops after the snapshot is saved but before the AOF is re-anchored, recovery sees that the old AOF checkpoint names an earlier snapshot and skips it instead of replaying stale writes.

on `SIGINT` or `SIGTERM`, `ember-server` runs a two-phase shutdown (`crates/ember-server/src/server.rs`). phase 1 stops listeners (RESP, TLS, and gRPC) and drains active client connections (up to a 5-second drain timeout). phase 2 signals every shard (`shard_shutdown_tx`) to drain remaining queued requests, drive any in-flight background snapshot to completion (`finish_on_shutdown`, sending `SnapshotMsg::Finish` and re-anchoring the AOF), and flush and fsync its AOF before worker runtimes exit.

recovery reads the files in `ember-persistence` and writes into the shard's keyspace in `ember-core` (`shard/persistence.rs`):

1. load the snapshot if one exists, leaving out keys whose TTL ran out while the server was down
2. read the whole AOF once without applying anything, to find where replay starts and to catch corruption
3. replay the AOF on top. each record becomes the request that wrote it and runs through the shard's normal dispatch, so replay behaves exactly like the original commands
4. if a file can't be read, the server exits without changing it. this covers a file that is corrupt partway through, one encrypted with a key that wasn't given, and one in a format the build doesn't support. a shard that started anyway would save its partial state over the file at the next rewrite or snapshot. a partial record at the end of the AOF, left by a crash during a write, is cut off and does not stop the start

memory limits are off during replay, since every recovered key was stored once already.

### encryption at rest

when the `encryption` feature is enabled and a key file is given, AOF records and snapshot entries are encrypted with AES-256-GCM. a header flag marks an encrypted file (see `crates/ember-persistence/src/frame.rs`).

encryption is done per record, keeping incremental replay simple and avoiding decrypting an entire file just to read one record. each record is encrypted with a fresh random 12-byte nonce from `OsRng` and stored inline as `[nonce: 12B][ciphertext][tag: 16B]`. each file is capped at `MAX_ENCRYPTED_FRAMES = 1 << 30` encrypted frames (with a soft rekey threshold at `REKEY_THRESHOLD_FRAMES = 1 << 29`) to keep AES-GCM random-nonce collision probability well below NIST SP 800-38D limits (`crates/ember-persistence/src/encryption.rs`, `crates/ember-persistence/src/frame.rs`).

each file header holds a random 16-byte salt, and the file's records are encrypted with a subkey derived from the master key and that salt using HKDF-SHA256 (bound to the file header: magic, version, flags, and for v7 shard-bound AOFs, shard ID). no subkey encrypts more than one file, so a record copied into another file or shard fails to decrypt. each record is also authenticated with its 0-based frame position as AAD, so records can't be reordered, repeated, or removed from the middle. to append to an existing AOF, the writer first counts the records already in it.

with a key, plaintext files are refused, since anyone who can write to the data directory could otherwise swap one in. two changes go undetected: an AOF cut short after a whole record, which looks the same as a crash during a write, and a whole file replaced by an older one encrypted with the same key.

offline key rotation (`ember-server --rotate-key --data-dir ... --encryption-key-file ... --new-encryption-key-file ...`, implemented in `crates/ember-persistence/src/rotate.rs`) rotates all encrypted shard snapshots and AOFs in two phases while the server is stopped and `data-dir/.lock` is held:

1. stage and verify: every `shard-*.snap` and `shard-*.aof` is decrypted and validated under the current key, re-encrypted with a fresh random salt under the new key into a sibling `*.rotate.tmp` file (preserving each snapshot's `snapshot_id` so AOF checkpoints stay valid and upgrading legacy v6 encrypted AOFs to v7 shard-bound AOFs), fsynced, and read back end-to-end under the new key to verify decryptability and entry/record counts. any failure deletes all `*.rotate.tmp` files and leaves live files untouched.
2. atomic swap: every verified `*.rotate.tmp` file is atomically renamed over its live target, and `data-dir` is fsynced.

## clustering and replication

**main code:** `crates/ember-cluster/src/`, `crates/ember-server/src/cluster/`, `crates/ember-server/src/replication.rs`

the cluster layer sits above the local shard engine.

### hash slots and routing

cluster routing follows the Redis Cluster model:

- 16,384 hash slots
- CRC16 slot calculation
- hash tags with `{...}` for colocating related keys
- `MOVED` and `ASK` redirects during topology changes

slot ownership is tracked separately from local shard ownership. first a request has to land on the right node, then the node's local engine sends it to the right shard.

### membership and topology changes

membership and failure detection use SWIM-style gossip. cluster configuration follows the Redis Cluster model: each primary owns its slots at a config epoch and announces them over gossip. when two nodes claim the same slot, the higher epoch wins, and ties go to the higher node id. a replica that wins a failover election claims its primary's slots at a new epoch. there is no separate consensus group. normal reads and writes stay local to the node that owns the slot.

`GossipEngine` (`crates/ember-cluster/src/gossip/`) relays accepted `RoleChanged` and `SlotsChanged` updates epidemically through its bounded `DisseminationQueue` (piggybacked on outgoing `Ping` and `Ack` datagrams, capped at 40 KiB) and attaches periodic anti-entropy reminders of the sender's local slot claim and `local_role` so peers converge even after packet loss. it tracks `role_incarnations` separately from `MemberState::incarnation` so liveness `Alive` updates cannot mask pending `RoleChanged` anti-entropy at the same incarnation, stale `Welcome` entries cannot certify outdated roles, and empty `SlotsChanged` updates cannot flip a replica back to primary.

`crates/ember-server/src/cluster/` is the bridge between the generic cluster crate and the running server. it owns the local `ClusterState`, the gossip engine and the migration manager.

### replication

replication is a primary-to-replica stream built on top of the same persistence primitives used for local durability:

1. a replica connects, and in a handshake each side proves it holds the cluster secret
2. the primary sends one in-memory snapshot per shard plus the current offset
3. the replica loads those snapshots and acknowledges their offsets
4. the primary streams incremental `AofRecord` updates, and the replica acknowledges them as it applies them

each record a shard writes gets the next per-shard offset. a shard collects its records during a burst of requests and sends them as one `ReplicationEvent` on a broadcast channel, so the shards lock the channel once per burst. for each replica, the primary moves those events into a queue of its own, up to 256 MiB. records written during a full sync wait there until the replica has loaded it. a replica that falls further behind is told to resync and starts over with a full sync. the replica applies records in batches, one message per shard. the acknowledged offsets drive the `WAIT` command, which counts a replica only once it has loaded its full sync.

### slot migration

live resharding moves slots between nodes without taking the cluster offline. while a slot is in motion, the source and target coordinate with migration state plus `ASK` redirects. once the move is final, clients see `MOVED` and can update their slot map permanently.

## optional features

ember keeps several subsystems behind compile-time features so the default binary stays smaller and simpler.

| feature | effect |
|---|---|
| `vector` | adds HNSW-backed vector similarity search and the `V*` command family |
| `protobuf` | adds schema-aware protobuf storage and `PROTO.*` commands |
| `grpc` | exposes the engine through a tonic gRPC service in addition to RESP |
| `encryption` | enables encrypted persistence files |

these features are wired through the same engine rather than creating a separate execution path.

for example:

- vector commands still route through `ShardRequest` and the normal shard loop
- protobuf values still live in the same keyspace as other values
- gRPC translates requests into the same engine operations the RESP path uses

## background work

a few subsystems run off the main request path:

| subsystem | purpose |
|---|---|
| drop thread | frees large collections without stalling a shard |
| background snapshot writers | encode, encrypt, fsync, and commit per-shard snapshots via `spawn_blocking` |
| metrics and ops-rate tasks | collect stats for Prometheus, `/health`, and `instantaneous_ops_per_sec` |
| keyspace notification task | listens for expired-key broadcasts when enabled |
| gossip / cluster tasks | drive membership, reconciliation, and failover work |
| replication server | streams snapshots and AOF records to replicas |

the general pattern in ember is consistent: keep the shard loop focused on request execution, and push blocking or cleanup-heavy work to dedicated background tasks when that makes latency more predictable.

if you are tracing a bug through the stack, the usual starting points are:

- `crates/ember-server/src/connection/` for command parsing and dispatch
- `crates/ember-core/src/shard/mod.rs` for shard execution
- `crates/ember-core/src/keyspace/` for data structure behavior
- `crates/ember-persistence/src/` for durability and replay
- `crates/ember-server/src/cluster/` and `crates/ember-cluster/src/` for distributed behavior
