# Ember → Pith Rewrite Plan

Experimental branch: `exp/pith-rewrite` (branched from `main` `29e76d3f`).
All PRs for this effort merge into `exp/pith-rewrite`; `main` stays untouched.

## Goals & Non-Negotiable Principles

1. **Human readability first:** Idiomatic Pith following Pith's `STYLE.md` — clean modules, clear names, shallow control flow, concise doc comments on every `pub` item, zero clever obfuscation.
2. **Memory safety:** Zero `unsafe` in application logic (any tiny FFI wrappers isolated in a single module), verified with `PITH_CHECK_COUNTS=1` (static ARC balance) and `PITH_QUARANTINE=1` (runtime UAF detection).
3. **Security parity:** Enforce every wire & resource bound Ember enforces today — strict RESP frame limits (`MAX_NESTING_DEPTH = 64`, `MAX_ARRAY_ELEMENTS = 1_048_576`, `MAX_BULK_LEN = 512 MiB`, `MAX_INLINE_LEN = 64 KiB`, `MAX_LENGTH_LINE = 32`), HTTP-on-RESP smuggling rejection (`POST`/`Host:`), CR/LF response-splitting sanitization, overflow-checked integer arithmetic, read/write/idle timeouts, connection caps, and clean memory limits.
4. **Reliability:** Graceful `SIGINT`/`SIGTERM` drain via `std.shutdown`, clean partial-frame accumulation across arbitrary TCP splits, explicit error propagation (`T!` / `T!E`), and thorough unit + integration tests.
5. **Dramatic simplification & higher performance:**
   - Replace Rust Ember's ~4,500 LOC of async shard-actor channel/oneshot/batch-dispatch plumbing with Pith's compile-time-checked `guard shard_mu[N]:` striped shards (`E271`, `E276`, `E309`–`E312`) and direct `ByteBuffer` reply streaming.
   - Leverage Pith's inline struct maps (`#1695` — 5 B/slot Swiss index + SSO keys + inline `Entry` structs with zero per-entry heap boxes), fused slice lookups (`map_find_slice_inline`), SIMD byte scanning (`std.bytes`), and LLVM 23 `--release` native codegen (`PITH_CPU=native`).
   - Target **5–8× fewer lines of code** per subsystem while matching or beating Rust Ember on both throughput (P=1 through P=256) and per-key RSS.

## Phased Roadmap

### Phase 1 — Proof of Concept: Core RESP3 + Sharded KV Server *(Done)*
Proves the architecture, ergonomics, safety, memory footprint, and head-to-head performance against Rust `ember-server` using the existing `ember-cli benchmark` harness.

| Pith Module (`pith/`) | Scope | Replaces (Rust) |
|---|---|---|
| `pith.toml` | Package manifest (`root = "main.pith"`) | Workspace `Cargo.toml` |
| `slots.pith` | CRC16-CCITT (`Array[UInt16, 256]`), `{tag}` extraction, `key_slot`, 64-bit FNV-1a `shard_for_key` | `ember-protocol/src/slots.rs` + `engine.rs::shard_index` |
| `resp.pith` | RESP3 `Frame` enum, streaming/two-pass `parse_request` & `parse_frame` with full security limits + inline quotes + HTTP rejection, `serialize` / `serialize_bounded` into `ByteBuffer` with CR/LF sanitization | `ember-protocol/src/{parse,serialize,types,error}.rs` |
| `command.pith` | `Command` enum + parser for core String/Key/TTL/Server commands (`PING`, `ECHO`, `GET`, `SET` w/ `EX`/`PX`/`EXAT`/`PXAT`/`NX`/`XX`, `SETEX`, `PSETEX`, `GETDEL`, `GETSET`, `GETEX`, `DEL`, `UNLINK`, `EXISTS`, `INCR`, `DECR`, `INCRBY`, `DECRBY`, `APPEND`, `STRLEN`, `MGET`, `MSET`, `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT`, `TTL`, `PTTL`, `PERSIST`, `TYPE`, `DBSIZE`, `FLUSHDB`, `FLUSHALL`, `INFO`, `COMMAND`, `QUIT`) | `ember-protocol/src/command/{mod,parse/strings,parse/keys,parse/server}.rs` |
| `keyspace.pith` | Pure lock-free `Keyspace` using inline-struct `Map[Bytes, Entry]`, monotonic clock expiry, lazy + active expiration, O(1) memory accounting, `noeviction` and `allkeys-lru` eviction, hit/miss/evicted/expired stats | `ember-core/src/{time,memory,expiry}.rs` + `keyspace/{mod,string,ttl,keys}.rs` |
| `engine.pith` | Compile-time-guarded striped sharded engine (`guard shard_mu[64]:`), direct zero-copy `GET` into client `ByteBuffer`, runtime `--shards 1..=64`, background active-expiry ticker | `ember-core/src/{engine,shard/mod}.rs` + `connection/{route,dispatch,response}.rs` |
| `server.pith` | Pipelined TCP RESP3 server with zero-alloc hot path for `GET`/`SET`/`DEL`/`INCR`/`PING` + general `Command` fallback for all commands & inline protocol, connection limits, timeouts, `std.shutdown` graceful drain | `ember-server/src/{server,connection/mod,connection/execute}.rs` |
| `main.pith` | `std.cli` argument parsing (`--host`, `--port`, `--shards`, `--maxmemory`, `--eviction`, `--max-clients`), startup banner, signal handling | `ember-server/src/main.rs` |
| `bench_micro.pith` | Microbenchmarks mirroring Rust Criterion (`parse_request`, `serialize`, `keyspace_get`, `keyspace_set_overwrite`) | `ember-protocol` / `ember-core` Criterion benches |

**Phase 1 Exit Criteria:**
- Passes `pith fmt --check`, `pith check --json`, `pith lint --json`, `pith doc --check`, `pith test --json`, `PITH_CHECK_COUNTS=1 pith build`, `PITH_QUARANTINE=1` test run, and `pith build --release`.
- Verified `Entry` inline map eligibility via `PITH_INLINE_MAPS=trace`.
- Head-to-head `ember-cli benchmark` run vs Rust `ember-server` (`50c`, `64B`, `P=1, 4, 16, 64, 256`, `SET` & `GET`), plus RSS & LOC logged in `pith/METRICS.md`.
- Every real Pith gap recorded in `/home/kacy/Work/code/pith/personal/language-limitations.md`.

---

### Phase 2 — Full Data Types & Key Commands *(Done)*
- **List (`list_val.pith`):** Circular ring-buffer deque with O(1) head/tail push/pop (`LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LRANGE`, `LLEN`, `LINDEX`, `LSET`, `LTRIM`, `LREM`, `LPOS`, `LINSERT`, `LMOVE`).
- **Hash (`hash_val.pith`):** `Map[Bytes, Bytes]` + swap-remove key index (`HSET`, `HMSET`, `HSETNX`, `HGET`, `HMGET`, `HDEL`, `HEXISTS`, `HLEN`, `HGETALL`, `HKEYS`, `HVALS`, `HINCRBY`, `HINCRBYFLOAT`, `HSCAN`, `HRANDFIELD`).
- **Set (`set_val.pith`):** Dense swap-remove member list + index map (`SADD`, `SREM`, `SMEMBERS`, `SISMEMBER`, `SMISMEMBER`, `SCARD`, `SPOP`, `SRANDMEMBER`, `SMOVE`, `SUNION`, `SINTER`, `SDIFF`, `SSCAN`).
- **Sorted Set (`zset.pith`):** Zero-cycle index-pool augmented SkipList + `Map[Bytes, Float]` (`ZADD` w/ `NX`/`XX`/`GT`/`LT`/`CH`, `ZREM`, `ZSCORE`, `ZMSCORE`, `ZRANK`, `ZREVRANK`, `ZRANGE`, `ZREVRANGE`, `ZRANGEBYSCORE`, `ZCARD`, `ZCOUNT`, `ZINCRBY`, `ZPOPMIN`, `ZPOPMAX`, `ZSCAN`).
- **Bitmap & HyperLogLog (`bitmap.pith`, `hll.pith`):** `SETBIT`, `GETBIT`, `BITCOUNT`, `BITPOS`, `BITOP`; Sparse/Dense 12 KiB `ByteArray` MurmurHash64A HLL (`PFADD`, `PFCOUNT`, `PFMERGE`).
- **Keyspace utilities (`glob.pith`, `keyspace.pith`, `engine.pith`):** `SCAN`, `KEYS`, `RENAME`/`RENAMENX`, `COPY`, `RANDOMKEY`, `TOUCH`, `MEMORY USAGE`, `SORT`, `OBJECT ENCODING`, `INCRBYFLOAT`, `GETRANGE`, `SETRANGE`, `MSETNX`.

### Phase 3 — Persistence & Encryption at Rest *(Done)*
- Thin `pith/sys.pith` `extern "c"` `blocking fn` wrappers for `open_append`, `fsync`, `fdatasync`, `ftruncate`, `flock`, `chmod(0600)`, atomic private writes, and parent-directory `fsync` (sole `unsafe` module in the codebase).
- Byte-for-byte Rust Ember binary wire compatibility (`pith/persist_format.pith`, `pith/crypto_store.pith`, `pith/persistence.pith`): `EAOF` v6/v7 (shard-bound encrypted AOF), `ESNP` v6 snapshots, HKDF-SHA256 per-file subkeys (`info = "ember file key" || bound_header`), AES-256-GCM position-authenticated frames, CRC32 framing + crash-safe torn-tail truncation, `<data_dir>/shards` manifest, and shared `.lock` mutual exclusion.
- Lock-free zero-alloc AOF staging (`Shard.aof_pending`), dedicated per-shard background writer green tasks (off-lock AES-256-GCM sealing + batched OS CSPRNG nonce pool + group-committed `appendfsync=always`), parallel 16-shard forkless `SAVE`/`BGSAVE`/`BGREWRITEAOF` with T0 `Checkpoint` anchoring, `LASTSAVE`, `INFO persistence`, `--save-interval`, and full bidirectional Rust ↔ Pith encrypted & plaintext binary interop.

### Phase 4 — Pub/Sub, Transactions, Blocking Ops, Security & Observability *(Done)*
- **Pub/Sub (`pubsub.pith`):** Bounded-channel exact & glob pattern broker (`SUBSCRIBE`, `UNSUBSCRIBE`, `PSUBSCRIBE`, `PUNSUBSCRIBE`, `PUBLISH`, `PUBSUB CHANNELS/NUMSUB/NUMPAT`) with full-duplex push writer over both plain TCP and TLS/mTLS.
- **Transactions (`blocking.pith`, `server.pith`):** Per-connection `MULTI`/`EXEC`/`DISCARD`/`WATCH`/`UNWATCH` with zero-overhead atomic `WatchTracker`, `EXECABORT` on queued errors, and watched-key optimistic-concurrency abort.
- **Blocking Pops (`blocking.pith`, `engine.pith`, `server.pith`):** FIFO `BLPOP`/`BRPOP`/`BZPOPMIN`/`BZPOPMAX` with zero blocking under locks (`E310`-clean) and instant wakeup on `LPUSH`/`RPUSH`/`LMOVE`/`ZADD`/`ZINCRBY`.
- **ACLs & Auth (`acl.pith`, `server_cmds.pith`):** Per-user ordered command/category/key/channel rules, constant-time SHA-256 verification (`std.crypto.subtle`), epoch-cached zero-lock fast path, `AUTH`, `ACL WHOAMI|LIST|USERS|GETUSER|SETUSER|DELUSER|CAT|LOG|SAVE|LOAD`, `--requirepass`, `--requirepass-file`, `--aclfile`, and `--protected-mode`.
- **Observability (`observability.pith`, `server_cmds.pith`):** `SLOWLOG GET|LEN|RESET`, `MONITOR` streaming with secret redaction, `CLIENT ID|GETNAME|SETNAME|LIST|KILL`, `CONFIG GET|SET`, `TIME`, and Prometheus `/metrics` + JSON `/health` HTTP server (`--metrics-port`).
- **TLS & mTLS (`server.pith`, `main.pith`):** Full native TLS 1.3/1.2 + mTLS client-certificate verification via `std.net.tls` (`--tls-port`, `--tls-cert-file`, `--tls-key-file`, `--tls-ca-cert-file`, `--tls-auth-clients`), off-loop async handshakes, beating Rust `tokio-rustls` by +47% on TLS GET!

### Phase 5 — Clustering & Replication *(Done)*
- **Replication (`replication.pith`, `engine.pith`):** Byte-for-byte Rust Ember v5 binary primary → replica protocol (`ClusterSecret` mutual HMAC-SHA256 challenge-response, chunked `ESNP` v6 full-sync snapshots, zero-alloc per-shard write staging with coalesced `repl_notify` & batched replica `MSG_ACK`s, `WAIT`, `ROLE`, `REPLICAOF`/`SLAVEOF`, `READONLY`/`READWRITE`, `INFO replication`, live Rust Primary → Pith Replica wire interop verified).
- **Cluster (`cluster.pith`, `server_cmds.pith`, `server.pith`):** 16,384-slot map with lock-free per-slot primary fast path (`slot_fast`, +64% SET / +81% GET vs Rust in cluster mode), `MOVED`/`ASK`/`CROSSSLOT`/`CLUSTERDOWN`/`TRYAGAIN`, `ASKING`, `DUMP`/`RESTORE`/`MIGRATE` (with SSRF guard & optimistic concurrency retry), SWIM UDP gossip over `std.net.udp` with indirect probes and HMAC auth, atomic `0600` `nodes.conf` persistence, epoch-voted automatic failover on primary crash, and manual `CLUSTER FAILOVER [FORCE|TAKEOVER]`.

### Phase 6 — Optional Modules, Native gRPC, Client SDK & CLI *(Done — Full Rewrite Complete!)*
- **Vector search (`vector.pith`, `keyspace.pith`, `persist_format.pith`):** Pure-Pith hybrid Exact (`<= 128` vectors) + multi-layer HNSW similarity index (`COSINE`, `L2`, `IP`; 4-way unrolled distance kernels; IEEE-754 little-endian `f32` `BINARY` batch codec; `VADD`, `VADD_BATCH`, `VSIM`, `VREM`, `VGET`, `VCARD`, `VDIM`, `VINFO`) with Rust-compatible `SNAP_TYPE_VECTOR=6` / `TAG_VADD=25` / `TAG_VREM=26` persistence.
- **Protobuf values (`proto_store.pith`, `keyspace.pith`, `engine.pith`):** Pure-Pith `SchemaRegistry` built on `std.protobuf` decoding real `FileDescriptorSet` binaries, write-time wire validation, dynamic nested dot-path field reflection (`PROTO.REGISTER`, `PROTO.SCHEMAS`, `PROTO.DESCRIBE`, `PROTO.SET`, `PROTO.GET`, `PROTO.TYPE`, `PROTO.GETFIELD`, `PROTO.SETFIELD`, `PROTO.DELFIELD`, `PROTO.SCAN`, `PROTO.FIND`), enabled via `--protobuf`, with Rust-compatible `SNAP_TYPE_PROTO=5` / `TAG_PROTO_SET=23` / `TAG_PROTO_REGISTER=24` checkpoint-surviving persistence.
- **Native HTTP/2 gRPC server (`grpc_server.pith`):** Built directly on `std.net.grpc.serve_stream` / `serve_stream_tls` serving `proto/ember/v1/ember.proto` (`--grpc-port`, TLS-capable) with ~90 unary RPCs, live server-streaming `Subscribe`, bidirectional-streaming `Pipeline` (`1.40M rps` at `P=16`), and ACL metadata authentication.
- **Client SDK & Standalone CLI (`client.pith`, `cli_main.pith`):** Reusable `EmberClient` (TCP + TLS 1.3/mTLS, `AUTH`, buffered RESP3, zero-copy batched pipelining, typed commands) and standalone `ember-cli` binary (`3.3 MB`, one-shot, interactive REPL, piped batch, `doctor`, `watch`, `cluster`, and multi-client pipelined `benchmark`).
