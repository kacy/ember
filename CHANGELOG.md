# Changelog

## Unreleased

### Memory Footprint Reduction
- Added direct-append `ValueSlab` (`src/slab.pith`), packing inline strings and compact `Hash`, `Set`, and `SortedSet` buffers (`<= 4,095 B`) into `<= 960 B` tcache-sized `Bytes` pages indexed by a single `Map[Bytes, Int]` of 63-bit handles with O(1) sealing and zero `unsafe` blocks.
- Switched compact `Hash`, `Set`, and `SortedSet` buffers to 1-byte compact lengths (`0..254` = 1 B, `0xFF + u32` = 5 B) and replaced per-member `List[Bytes]` inside `ZBlock` sorted sets with packed per-block `Bytes` + `List[Int]` spans.
- Replaced shadow LRU lists with direct Swiss-table `Map.random_key()` sampling and added parallel `expiring_dl` deadline storage so expiring keys stay in `ValueSlab` and active expiry sweeps without probing hash tables.
- Cut 100k-item RSS per entry by 48% to 69%: 64B strings `271 B` -> `140 B` (`allkeys-lru` `384 B` -> `137 B`), 5-field hashes `274 B` -> `116 B`, 5-member sets `274 B` -> `86 B`, and 100k-member sorted sets `167 B` -> `81 B`, beating Redis 7.4.12 (`147 / 131 / 102 / 105 B` RSS) across all four measured data types and Dragonfly 2.2.1 (`265 B` RSS) on 5-member sets.
- Improved L3 cache locality lifted `ember-cli benchmark` (16 shards, 64B, P=16) to `12.89M` GET/s (`19.15M` at P=256, `32.42M` at 64 shards P=256), `10.14M` HGET/s, `9.76M` SADD/s, `8.87M` ZADD/s, `7.56M` SET/s, and `6.75M` HSET/s (`1.12M` SET/s and `1.50M` GET/s at P=1), while leading Redis and Dragonfly across all 8 steady-state `memtier_benchmark` workloads (`6.09M` SET/s, `7.14M` GET/s, `7.12M` mixed 1:10/s).

### Quantized, Filtered, and Parallel Vector Search
- Replaced metadata-only `QUANT F16|I8` with real contiguous 64-vector packed pages for `F32` (SIMD byte-offset kernels), `F16` (IEEE-754 binary16 with lazy 65,536-entry LUT), and `Q8`/`I8` (per-vector affine 8-bit scalar quantization with 8-byte unrolled integer dot products).
- Added in-place bounded layer-0 neighbor replacement and lazy `upper` layer allocation, cutting 100k x 128d RSS from `183 MB` (`v0.5.0`) to `121.6 MiB` (`F32`, `2,081` qps / `0.59ms` p99; `1,650` qps over gRPC), `97.7 MiB` (`F16`, `1,916` qps / `0.70ms` p99), and `84.5 MiB` (`Q8`, `2,805` qps / `0.47ms` p99).
- Added JSON metadata attributes (`VADD ... SETATTR <json>`, `VSETATTR`, `VGETATTR`) and flat-AST in-graph filtered HNSW search (`VSIM ... FILTER <expr>`, `src/vector_filter.pith`) with automatic low-selectivity fallback scan and AOF/snapshot persistence (`TAG_VSETATTR = 43`, `SNAP_TYPE_VECTOR_ATTRS = 8`).
- Added server-side parallel shard scatter-gather (`VSIM_MULTI`), reaching `1,145` qps (`1.26ms` p99, `5.8x` faster than sequential `VSIM`) across 16 partitions with `45,540` vec/s (`F32`) and `33,751` vec/s (`Q8`) parallel bulk insert.

### Drop-in Redis Ergonomics
- Added `HELLO [2|3] [AUTH user pass] [SETNAME name]` protocol negotiation returning RESP3 `%7` maps or RESP2 `*14` arrays, with `NOPROTO`, `WRONGPASS`, and `NOAUTH` handling, and standardized null replies to `$-1\r\n` so both strict RESP2 clients (such as `memtier_benchmark`) and RESP3 clients parse cache misses cleanly.
- Added atomic compare-and-swap and compare-and-delete primitives (`SET ... IFEQ|IFNE` and `DELEX key [IFEQ|IFNE]`).
- Added Redis 7 conditional expiration flags (`NX`, `XX`, `GT`, `LT`) to `EXPIRE`, `PEXPIRE`, `EXPIREAT`, and `PEXPIREAT`.
- Added atomic per-shard GCRA rate limiting (`RATELIMIT key max_burst count period [quantity]`) backed by auto-expiring string keys.
- Unified server version reporting (`EMBER_SERVER_VERSION`) across `INFO server`, `HELLO`, and `Makefile`'s `do-release` target.

## 0.5.0 (2027-01-01)

### Complete Pith Rewrite
- Rewrote `ember-server`, `ember-cli`, and the core engine completely from Rust (~113,000 LOC across 7 crates) to [Pith](https://pithlang.org) (`~26,200` production LOC across 29 modules under `src/` + `~2,500` LOC of integration tests, a **4.3x code reduction**), with **zero `unsafe` blocks** across the entire codebase.
- Single unified binary (`~8.4 MB` `ember-server`, `~3.3 MB` `ember-cli`, zero `libstdc++6` dependency) with vector similarity search (pure-Pith SIMD HNSW via `Float32Buffer`), protobuf storage (`--protobuf`), native HTTP/2 gRPC (`--grpc-port`, 130/130 RPCs), and AES-256-GCM encryption at rest (`--encryption-key-file`) all built in without compile-time feature flags.
- Compile times dropped from ~30s+ (Rust release) to ~5s for `ember-server` and ~3s for `ember-cli` using Pith's LLVM `--release` backend.
- Full verification under `pith fmt --check`, `pith check --json`, `pith lint --json` (0 warnings), `pith doc --check` (100% public doc coverage), `PITH_CHECK_COUNTS=1` (0 refcount imbalances), and `PITH_QUARANTINE=1` (all unit and integration test modules passing with poison-on-free UAF detection).

### Performance
- `memtier_benchmark` (48 connections, 64B, P=16): `7.14M` SET/s (`0.18ms` p99) and `7.89M` GET/s (`0.17ms` p99), **1.85x to 1.91x faster** than v0.4.10 Rust Ember, **2.05x to 2.07x faster** than Dragonfly 2.2.1 (`io_uring`), and **2.76x to 2.91x faster** than Redis 7.4.12, winning all 8 workloads on both ops/s and p99 latency.
- Pipeline scaling (`ember-cli benchmark`, 64B, 50c): `7.74M` SET / `8.30M` GET at P=16, `11.54M` / `12.34M` at P=64, `13.28M` / `14.16M` at P=256 (16 shards), peaking at **`17.45M` SET / `20.41M` GET** (`5µs`/`4µs` p99) at 64 shards.
- Monotonic shard scaling (`1` to `64` shards) and connection-storm resilience (`7.63M` SET/s at 1,000 concurrent connections, 6.4x v0.4.10 Rust Ember).
- NVMe persistence (`appendfsync everysec`, P=16): `6.11M` SET/s plaintext AOF and `5.28M` SET/s AES-256-GCM encrypted AOF (`4.90x` Redis plaintext AOF).
- Pub/sub fan-out (+23% to +70% across all 8 cases), Protobuf `PROTO.*` (+25% to +31%), and RESP3 sequential/pipelined (+20% to +49%) improved across the board.

### Breaking Changes
- Removed the Rust Cargo workspace (`crates/`, `Cargo.toml`, `fuzz/`, `ember-client` crate); official client SDKs remain `clients/ember-go`, `clients/ember-py`, and `clients/ember-ts` (`emberdb`) plus any standard RESP3/RESP2 Redis client.
- Configuration is driven by CLI flags and `EMBER_*` environment variables (`--maxmemory`, `--eviction`, `--max-clients`, `--grpc-port`, etc.); TOML `--config` files (`ember.example.toml`) and offline `--rotate-key` are not included in the initial Pith cutover (rotate encryption keys via replica sync).
- `--grpc-port` defaults to `0` (disabled until `--grpc-port 6380` or `EMBER_GRPC_PORT=6380` is set).
- Pure-Pith SIMD HNSW replaces the C++ `usearch` dependency (zero C++ dependencies and zero `unsafe`, trading peak single-key HNSW throughput for a pure-Pith implementation while still outperforming ChromaDB and Qdrant on single-key query speed).
- On-disk persistence formats v6 and v7: data directories created by `0.4.10` cannot be loaded in place and fail with `UnsupportedVersion`. Dump and restore data or start with a fresh data directory.
- Wire protocol compatibility: replication protocol v5 (chunked streaming full sync) and updated SWIM gossip framing prevent rolling cluster or replica upgrades from `0.4.x`.
- Removed modes: concurrent mode (`--concurrent`, `EMBER_CONCURRENT`, Helm `ember.concurrent`) and Raft (`openraft`) have been removed.
- Security and operational defaults: `--tls-auth-clients` defaults to `"auto"` (enforcing mTLS whenever `--tls-ca-cert-file` is set), `--cluster-auth-pass` is required on non-loopback cluster binds, `--protected-mode` defaults to `"yes"` across RESP, gRPC, and metrics listeners, shard-count manifest mismatches refuse startup, and plaintext persistence files are refused when encryption is enabled.
- SDK APIs: `ember-py` raises `EmberError` subclasses instead of `grpc.RpcError`, and `emberdb` (TypeScript) rejects with `EmberError` (`.grpcCode`) instead of `ServiceError` (`.code`).

### Added
- First-class HyperLogLog data type (`PFADD`, `PFCOUNT`, `PFMERGE`) with 14-bit precision (16,384 registers, ~0.81% standard error), automatic sparse-to-dense promotion (12 KiB packed dense registers), cached cardinality counts, single-shard and cross-shard multi-key `PFCOUNT` and `PFMERGE`, AOF (`PfAdd`, `PfSetRegisters`) and snapshot persistence, and replication support (`TYPE` returns `hyperloglog`, `OBJECT ENCODING` returns `sparse` or `dense`).
- Typed error classification and round-robin gRPC channel pooling across all three gRPC SDKs: `ember-go` (`*ember.Error`, sentinel errors, `DialPool`), `ember-py` (`EmberError` subclasses, `EmberPool`), and `ember-ts` (`EmberError` subclasses, `EmberPool`).
- Offline at-rest encryption key rotation (`ember-server --rotate-key --data-dir ... --encryption-key-file ... --new-encryption-key-file ...`) using a two-phase stage, read-back verify, and atomic swap protocol with data directory locking (#493).
- Standalone `cargo-fuzz` suite (`fuzz/`) covering RESP parsing, AOF decoding, snapshot decoding, and gossip/cluster codecs, plus deterministic stable-Rust regression suites (`fuzz_regression.rs`) and multi-node cluster chaos integration tests (#493).
- 130/130 gRPC RPC parity and bidirectional streaming `Pipeline` across `ember-go`, `ember-py`, and `ember-ts` (`emberdb`), backed by live-server E2E CI suites (#493).
- Production operational commands: `ACL SAVE`, `ACL LOAD`, `ACL LOG [count | RESET]`, `CLIENT KILL` (legacy `ip:port` and `ID`/`ADDR`/`TYPE`/`SKIPME` filters), and `CLUSTER REPLICAS`.
- Redis parity commands: `HMSET`, `RENAMENX`, `LPUSHX`, `RPUSHX`, `ZMSCORE`, `ZRANGEBYLEX`, `ZLEXCOUNT`, `BZPOPMIN`, and `BZPOPMAX`.
- Expanded `INFO` observability fields: `instantaneous_ops_per_sec` and `rejected_connections` in `INFO stats`; `used_memory_peak`, `used_memory_peak_human`, and `mem_fragmentation_ratio` in `INFO memory`; `persistence_enabled`, `rdb_bgsave_in_progress`, `rdb_last_bgsave_status`, and `aof_rewrite_in_progress` in `INFO persistence`.
- Async connection pooling (`Pool`, `PoolConfig`, `PooledClient`, `PoolStatus`) and expanded typed command and `Pipeline` coverage in `ember-client`.
- `ember-cli doctor` health diagnostic command and dynamic `COMMAND_TABLE`-driven REPL completions and help catalog.
- Expanded Criterion micro-benchmarks and automated benchmark regression CI (`bench/check-regression.py`, `.github/workflows/bench.yml`).
- ACL pub/sub channel rules matching Redis 7 (`&pattern`, `allchannels`/`&*`, `resetchannels`), shown in `ACL LIST` and `ACL GETUSER`. New users start with no channel access (the `default` user keeps all channels), `PSUBSCRIBE` requires an exact pattern rule match, and active subscribers disconnect if their channel permission is revoked (#483).
- `protected-mode` config (`--protected-mode`, `EMBER_PROTECTED_MODE`, default `yes`); Docker Compose and the Helm chart (`ember.protectedMode`) default to `no` for private container networks (#479).
- TLS and ACL username support in `ember-go` (`WithTLS`, `WithUsername`), `ember-py` (`tls`, `root_certificates`, `username`), and `ember-ts` (`tls`, `rootCerts`, `username`) (#478).

### Changed
- `BGSAVE`, `BGREWRITEAOF`, `--save-interval`, and encrypted AOF auto-rekey now run non-blocking forkless point-in-time background snapshots with pre-mutation CoW capture, 256-key cooperative draining, `spawn_blocking` I/O and encryption with an explicit `SnapshotMsg::Finish` sentinel, `post_snapshot_aof` delta replay, and two-phase `SIGTERM` shutdown draining (#493).
- Pub/sub now uses one bounded inbox per subscriber (1,024 messages) instead of polling per-channel receivers, preventing missed messages when subscribed to many channels; `UNSUBSCRIBE` stops delivery immediately and `PUBLISH` counts only delivered subscribers (#487).
- Failover elections now rank replicas by replication offset carried in gossip pings/acks (500 ms base delay + 1 s per further-ahead replica + up to 500 ms jitter). The gossip wire format changed and is incompatible with older nodes (#486).
- Local shard routing now hashes cluster `{tag}` hash tags (`extract_hash_tag`) so tagged keys land on the same shard for `RENAME`, `COPY`, and single-shard transactions; existing persisted data using tagged keys may map to different shards (#482).
- AOF and snapshot file format v6 (breaking vs v5) and shard-bound encrypted AOF v7: per-file HKDF keys bind the file header (magic, version, flags, shard ID), and snapshot trailers (`entry_count`, CRC, `shard_id`, random 64-bit `snapshot_id`) are stored in a sealed frame (#469).
- Framed AOF and snapshot format v5 (breaking vs earlier versions): doubled length header (`len` and `!len`) plus per-frame CRC32 to distinguish torn crash tails from mid-file corruption, header encryption flag, and absolute Unix-ms expiry timestamps in snapshots (#450).

### Removed
- Concurrent mode (`--concurrent`, `EMBER_CONCURRENT`, config `concurrent`, Helm `ember.concurrent`); the sharded engine is faster and supports full persistence, replication, and all data types (#446).
- Raft and `openraft`; gossip and config epochs now manage slot ownership and failover directly (`raft-port-offset` and `--cluster-raft-port-offset` remain accepted as no-ops for config compatibility) (#443).

### Performance
- Replication overhaul: per-replica primary send queues (up to 256 MiB), per-burst shard event batching, and batched replica application cut a 1.26M-key full sync from 13.5 s to ~1 s and keep replicas caught up at 1.1M writes/sec (#455).
- Cluster mode command hot path now reads cluster and migration state once under a shared lock instead of taking a global async mutex per command, lifting throughput from 320k to ~860k ops/s (P=1) and ~2.3M ops/s (P=16) on 32 cores (#453).

### Fixes
- Second-pass reliability, CLI/SDK, and release-pipeline hardening: synthetic `Del` expiry propagation and snapshot `keep_expired` replay so post-snapshot `PERSIST`/`EXPIRE` and expired-key reuse survive recovery and replication, chunked 4 MiB streaming full replication sync (`REPL_VERSION` 5) for shards larger than 513 MiB with `settle_burst()` before offset capture, encrypted AOF `MAX_ENCRYPTED_FRAMES` online recovery via `BGSAVE`, replica full-sync schema persistence, accurate sparse HyperLogLog sizing, and replication restore bypassing `max_memory`, `ClusterState` lower-epoch self-refutation support, `on_role_changed` slot unassignment, `CLUSTER FAILOVER` sync guard, `ClusterSecret` `ZeroizeOnDrop` and mode checks, Prometheus memory/persistence gauges and `INFO persistence` AOF health fields, gRPC synchronous post-recovery bind, `nopass` named ACL auth alignment, `Set`/`GetEx`/`BitPos`/random-member/vector validation fixes, `MULTI` rejection for `AUTH`/`MONITOR`/`SUBSCRIBE`, `ember-cli` non-zero error exit codes, `-u`/`--user`, `cluster replicas`, mTLS client certificates across `ember-client`/`ember-cli`/Go/Python/TypeScript, typed HyperLogLog in `ember-client`, Python/TypeScript RPC timeouts, TLS `--healthcheck`, macOS jemalloc THP cfg gate, ARM64 `JEMALLOC_SYS_WITH_LG_PAGE=16`, multi-arch Docker and `release.yml` cross-compile + dry-run fixes, `docker-compose.yml` named volumes, Helm `fsGroup: 65532` / `ember.shards` / `startupProbe`, and Apache-2.0 `LICENSE` bundling.
- Pre-release reliability, security, and SDK hardening: Phase 2 shutdown waits for in-flight writes and active gRPC `Subscribe`/`Pipeline` streams, ACL username and glob pattern whitespace/control-character rejection, symlink and `0o600` temp-file creation across persistence and key rotation, encrypted AOF auto-rekey retry backoff and client-save coordination, `BGREWRITEAOF` rejection when AOF is disabled, HyperLogLog duplicate-key deduplication and `max_command_memory` bounds, `PUNSUBSCRIBE` pattern validation, SWIM gossip rate limits, unsolicited-`Ack` filtering, `SlotsAnnounce` sender verification, redundant `RoleChanged` relay trimming, and replica-to-primary promotion event alignment, gRPC `Pipeline` error-kind mapping, positive `OOM` prefix matching for `RESOURCE_EXHAUSTED` across Go, Python, and TypeScript SDKs, Python pipeline stream cancellation on error, and TypeScript `Pipeline.raw` ID correlation safety.
- Pre-release durability, cluster, server, and packaging hardening: T0 `Checkpoint(S_new)` anchoring for forkless `BGSAVE` and `BGREWRITEAOF`, bounded CoW and delta buffers, zero-clone `FLUSHDB`, off-thread streaming AOF compaction, clean burst boundaries before snapshots, resumable commit-journaled Phase 2 key rotation, SWIM gossip stale-role, reversion, and self-refutation fixes, `ACL LOG` truncation and dedicated lock, `ember_client::Pool` recovery on `NOAUTH`, Phase 2 shutdown rollback for blocking pops, vendored `ember.proto` for crates.io gRPC installs, `emberdb` npm provenance and ESM exports, `Dockerfile` protected mode default, and `ember-server --version` (#496).
- Cluster gossip now relays `RoleChanged` and `SlotsChanged` updates epidemically, piggybacks `local_role` anti-entropy on `Ping`/`Ack`, tracks `role_incarnations` separately from liveness incarnations, and avoids certifying stale `Welcome` roles or empty `SlotsChanged` role flips.
- Upgraded `google.golang.org/grpc` to `v1.83.2` in `clients/ember-go` to resolve CVE-2026-84445 (#492).
- `CLUSTER REPLICATE` now wakes and clears blocked `BLPOP`/`BRPOP` clients so streamed primary pushes cannot diverge replica list state (#485).
- Expiry and `MIGRATE` fixes: lazy expiration emits `expired` keyspace events, `EXPIREAT`/`EXPIRETIME` follow wall-clock steps (NTP/VM resume), and `MIGRATE` retries if the source key changes before deletion (#484).
- Config and command edge cases: reject zero `stats-poll-interval-secs` / `replication-broadcast-capacity`; support IPv6 `--host` (`::`, `::1`); reject `CONFIG SET maxmemory` below 1 byte/shard; serialize `CONFIG REWRITE`; fix `slowlog-max-len 0`; keep 300 s write timeout active when `idle-timeout-secs = 0`; `BITOP` over empty keys deletes destination; fix `PEXPIRETIME` overflow past `i64::MAX`, exact `2^63` float formatting, and trailing `VADD_BATCH` options (#481).
- Gossip now updates a promoted replica's role to primary when its higher-epoch slot claim arrives (#480).
- CLI, `ember-client`, and SDK fixes: `cluster reshard` halts on `GETKEYSINSLOT`/`SETSLOT NODE` errors, rolls back failed `MIGRATING` slots, requires unambiguous node ID prefixes, and handles bracketed IPv6; `benchmark` handles failed connects/auth and rejects `--clients 0`/`--keyspace 0`; `--tls-ca-cert` and `--tls-insecure` enable TLS automatically; REPL omits auth/password commands from history; `ember-client` preserves pub/sub messages arriving during subscribe handshake and skips unparseable OS certs (#478).
- Pub/sub fixes: lagged subscribers keep receiving on affected channels; duplicate `PSUBSCRIBE` is a no-op; gRPC `Subscribe` blocks instead of polling every 1 ms and cleans up on disconnect (#477).
- Startup and shutdown: exit on worker bind failure and make late-starting workers observe shutdown signals (#476).
- Replication fixes: drop non-acking replicas; resync on replica apply error instead of acking; `WAIT` waits for full-sync completion across all shards; sync protobuf schemas to replicas; release full-sync buffers; scope `ASKING` strictly to the next command; reject `EXEC` during failover pause; report `MIGRATE` source delete failures and clamp near-zero TTLs (#475).
- Cluster commands: replicas return `MOVED` for slots owned by other primaries; `CLUSTER FORGET` clears slots and gossip probes; `CLUSTER MEET` drops temporary handshake IDs; `CLUSTER REPLICATE` rejects nodes owning slots; `CLUSTER SETSLOT NODE` rejects unknown nodes and replicas (#474).
- Elections and gossip: promoted replicas adopt their winning epoch; `CLUSTER FAILOVER` returns errors on failure; deduplicate overlapping elections; serialize `ADDSLOTS`/`DELSLOTS` with epoch checks; ignore gossip `Alive` address overrides; bound `PingReq` relays (1,024), `Join` welcomes (16/s), and piggyback size (<40 KiB) (#473).
- Cluster role and quorum: treat newly seen nodes as primaries until informed otherwise; seed saved peer roles/slots on restart; count only slot-owning primaries toward write quorum and elections; restrict votes to known replicas of failed primaries; demote displaced primaries on higher-epoch slot takeover (#472).
- `MIGRATE`, RESP parsing, and `CLIENT SETNAME`: restrict `MIGRATE` to cluster mode and known cluster nodes (`@admin`, 64 KiB reply cap); require flat bulk-string RESP request arrays with streaming length checks and 64 KiB blank-line limit; restrict `CLIENT SETNAME` to printable ASCII <= 1,024 bytes (#471).
- TLS, protected mode, and metrics: `port = 0` disables plaintext listener for TLS-only standalone servers; protected mode inspects the `default` ACL user; metrics HTTP server enforces protected mode, 64 max connections, 5 s header timeout, and 30 s connection timeout; add 50 ms accept-error backoff; `/health` reports live `maxmemory` (#470).
- ACL fixes: evaluate rules in order (last match wins); accept `#<sha256>`/`!<sha256>` rules in `ACL SETUSER` and `--aclfile`; make `ACL DELUSER` atomic when `default` is listed; restrict unauthenticated sessions to `AUTH`/`PING`/`ECHO`/`QUIT`; enforce live revocations on `MONITOR`, pub/sub, and gRPC streams; place `PROTO.REGISTER` in `@admin` and `@dangerous` (#468).
- `VADD_BATCH` fixes: enforce vector dimension match, take last vector for duplicate elements, clean up failed index inserts, and return errors while persisting only applied/removed entries (#467).
- Memory and eviction: reject writes larger than shard limit before evicting; enforce `maxmemory` on `GETSET`, `MSETNX`, `PROTO.*`, `*STORE`, `LMOVE`, `SMOVE`, `COPY`, `LSET`, `SETRANGE`, and `SETBIT`; protect source keys from self-eviction; preserve TTL on self-`LMOVE` (#466).
- `BLPOP`/`BRPOP`: deliver at most one element across shards, return `WRONGTYPE` immediately on non-list keys, persist popped element to AOF before replying, and wake waiters on `RENAME` (#465).
- AOF durability: fail replies when burst AOF write fails; propagate shard errors from `BGSAVE`, `BGREWRITEAOF`, `FLUSHDB`, `FLUSHALL`, and auto-save; support recovering frames >512 MiB; fsync new AOF headers and shard manifest; allow `BGREWRITEAOF` on full disk; fail startup if AOF cannot open; reject `tls-port == port` (#464).
- Ordering and replay: preserve pipeline order for multi-key/server commands; fix `WATCH` on delete+recreate, `FLUSHDB`, and newly created keys; defer expiry cleanup until AOF replay finishes (#463).
- Memory and overflow bounds: stream length-prefixed AOF/snapshot/`RESTORE` fields; enforce `maxmemory` and score/HNSW bounds on `RESTORE`; size scan buffers by collection length; count `UNWATCH` in `MULTI` limits and abort `EXEC` on queued ACL/arity errors; bound `ADDSLOTSRANGE` and slot arguments; cap gossip config epochs at `u64::MAX / 2` (#462).
- Crash fixes: total-order float sorting in `SORT`/`ZINTER`/`ZUNION`; reject NaN/Inf scores in `ZINCRBY` and gRPC; fix `WAIT n 0` blocking and timeout overflow; reject repeated/map paths in `PROTO.SETFIELD`/`DELFIELD` (#461).
- Gossip hardening: timestamp signed gossip messages with 30 s replay window; split large `Welcome` replies across UDP datagrams; remove unused `Left` update (#460).
- Security fixes: sanitize CR/LF in simple string and error replies; enforce ACLs on `MULTI`/`EXEC`/`DISCARD`/`WATCH`/`UNWATCH`; reject non-ASCII encryption key files; refuse plaintext persistence files when encryption is enabled; authenticate encrypted frames with file position AAD (#459).
- Connections and auth: fix `MULTI`/`EXEC`/`WATCH` in batches with `AUTH`; make `ACL SETUSER` atomic on invalid rules; cap queued transaction memory at 128 MiB; preserve config file permissions during `CONFIG REWRITE`; count gRPC connections toward `maxclients` (#458).
- gRPC listener now inherits TLS/mTLS config when `tls-port` is set and rejects `tls-port == grpc-port` (#457).
- Replication hardening (protocol v4): mutual cluster-secret challenge-response handshake, 10 s handshake timeout (16 concurrent max), 60 s idle timeout with 10 s heartbeats, streaming replica buffers, and flushed shard-mismatch errors (#456).
- `WAIT` waits for replica full-sync completion; `INFO replication` reports live streaming `connected_replicas` and `sync_full` (#455).
- Failover safety: require majority of all primaries (including failed primary), limit one vote per primary per failed primary for 2x node timeout, return `CLUSTERDOWN` on isolated primaries, preserve replica roles in `Welcome`, and keep incarnation monotonic on `Dead` refutation (#452).
- Slot migration: `MIGRATE` sends `ASKING` before `RESTORE`, supports `AUTH`/`AUTH2`/`COPY`/`NOKEY`, sends `ASK` for absent keys during migration (`TRYAGAIN` on split multi-key commands), and `cluster reshard` forwards auth and stops on errors (#451).
- AOF durability: flush burst writes to the OS before replying under all fsync policies, truncate partial failed writes, reject writes on any AOF write/fsync error until retry succeeds, fsync directory on rewrite, and fsync on shutdown (#449).
- `GETEX` with a past deadline deletes the key instead of logging `PERSIST` (#448).
- Disable transparent huge pages in jemalloc (`thp:never`) and warn at startup when THP is `always` on non-jemalloc builds (#447).
- Gossip partition recovery: resend updates, keep probing dead nodes for refutation, and include slot claims in acks (#444).

## 0.4.10 (2026-07-04)

### Features
- `PROTO.SCAN` and `PROTO.FIND` commands for the protobuf schema registry (#341).

### Fixes
- AOF recovery: roll back to snapshot state on mid-file corruption instead of applying a partial AOF prefix (#355).
- Fixed `vector` feature compilation and added it to CI (#360).
- Dockerfile `HEALTHCHECK` now uses `ember-server --healthcheck` (#355).
- Helm chart mounts `requirepass` from a Kubernetes Secret via `EMBER_REQUIREPASS_FILE` and adds `ember.existingSecret` (#355).
- Log final AOF sync error on clean shutdown (#355).
- Fixed cluster test flakiness and missing `ember-cli` binary in test builds (#343).
- Bumped `aws-lc-sys` to 0.42.0, clearing RUSTSEC-2026-0045/0047/0048 (#363).

### Deprecations
- Deprecated concurrent mode (`--concurrent` / `EMBER_CONCURRENT`) with a startup warning (#358).

### Internal
- Regenerated Python and TypeScript client stubs and added CI gates for MSRV (1.93), client builds, proto drift, and `vector` (#356, #360).
- Moved `key_slot` and `SLOT_COUNT` to `ember-protocol`, removing `ember-core`'s dependency on `ember-cluster` (#358).
- Split `execute.rs` into `exec/` modules and moved `COMMAND_TABLE` to `ember-protocol` (#340, #344).
- Split `grpc.rs` into per-command-family modules and added an end-to-end cluster failover test (#359, #361).
- Refreshed architecture, Helm, compatibility, and contributing docs (#362).

## 0.4.9 (2026-02-27)

### Features
- Bitmap commands: `GETBIT`, `SETBIT`, `BITCOUNT`, `BITPOS`, `BITOP` (#316, #330).
- `LMPOP` and `ZMPOP` multi-key pops (#317).
- `EXPIREAT`, `PEXPIREAT`, `EXPIRETIME`, `PEXPIRETIME`, `GETSET`, `MSETNX`, `SMOVE`, `SINTERCARD`, and count args for `LPOP`/`RPOP` (#315, #318).
- `HRANDFIELD` and `ZRANDMEMBER` (#319).
- Redis 6.2+ commands: `LMOVE`, `GETDEL`, `GETEX`, `ZDIFF`, `ZINTER`, `ZUNION` (#299).
- `COMMAND`, `HINCRBYFLOAT`, `ZDIFFSTORE`/`ZINTERSTORE`/`ZUNIONSTORE`, `FLUSHALL`, `MEMORY USAGE`, `WAIT` (#312, #324, #331).
- Keyspace notifications (`__keyevent@0__:expired` and write events) (#313).
- Automatic snapshot scheduling (`--save-interval` / `save-interval-secs`) (#300).
- Live `CONFIG SET` support for `maxmemory` and `maxmemory-policy` (#312).
- `ember-client` async RESP3 Rust library with pipelining, reused by `ember-cli` (#297, #302, #303).
- `ember-ts` TypeScript client published as `emberdb` on npm (#308, #309, #332).
- 39 new gRPC RPCs across server, CLI, and client SDKs (#306, #320).
- `ember-cli` watch mode and batch mode (#298).

### Fixes
- `BITOP` cross-shard correctness (#330).
- Cluster reports `cluster_state:ok` on bootstrap (#339).
- Eliminated production panics in client decoder and server startup (#322).
- Auth failure metrics, command memory budget, migration progress reporting (#323).
- Replication send-failure counter and Go client subscribe error propagation (#325).
- Switched Raft log persistence from `bincode` to `postcard`; dropped `atomic-polyfill` (#296, #329).
- Prometheus counters, crash recovery hardening, TLS tests (#314).
- Regenerated Go client protobuf stubs (#337).

### Docs
- Refreshed compatibility guide (#335).

## 0.4.8 (2026-02-25)

### Performance
- Moved `WATCH` version tracking to a lazy side table, compacted entry metadata, and reduced `ENTRY_OVERHEAD` from 128 to 104 (#284-287).
- Skipped `touch()` timestamp updates when eviction is disabled (#287).
- Packed hash encoding for small hashes, cutting hash memory from ~451 to ~240 B/key (#276).
- Binary-encoded `VADD_BATCH` for faster vector inserts (#271-272).

### Fixes
- Adjusted `ENTRY_OVERHEAD` to 104 for cross-platform CI compatibility (#292-294).
- Rate-limited `ENOSPC` handling for AOF writes (#249).

### Docs
- Updated benchmark results and added code of conduct, performance tuning guide, and production checklist (#270, #281-282, #288-290).

## 0.4.7 (February 2026)

### Features
- ACL system with per-user command and key permissions.
- `WATCH` / `MULTI` / `EXEC` / `DISCARD` transactions with optimistic locking.
- `BLPOP` / `BRPOP` blocking list operations with per-shard waiter registries.
- `MONITOR` command and `/health` HTTP endpoint.
- `SSCAN`, `HSCAN`, `ZSCAN` cursor-based collection scans.
- `CLIENT ID`/`SETNAME`/`GETNAME`/`LIST`, `COPY`, `OBJECT`, `TIME`, `LASTSAVE`, `ROLE`, `RANDOMKEY`, `TOUCH`, `SORT`.
- Expanded sorted set, set, list, and string command coverage (`ZREVRANK`, `ZREVRANGE`, `ZCOUNT`, `ZINCRBY`, `ZRANGEBYSCORE`, `ZREVRANGEBYSCORE`, `ZPOPMIN`, `ZPOPMAX`, `SUNION`/`SINTER`/`SDIFF` + `*STORE`, `SPOP`, `SRANDMEMBER`, `SMISMEMBER`, `LINDEX`, `LSET`, `LTRIM`, `LINSERT`, `LREM`, `LPOS`, `SETNX`, `SETEX`, `PSETEX`, `GETRANGE`, `SETRANGE`, `SUBSTR`).
- TOML config file support with `CONFIG GET`/`SET`/`REWRITE`, `ember.example.toml`, Docker Compose quickstart, and Apache 2.0 license.

### Performance
- Thread-per-core workers with `SO_REUSEPORT`, `split_to` zero-copy read loop, `CompactString` inline keys (<=24 bytes), batch pipeline dispatch, compact hash encoding, and Linux CPU pinning.
- Keyspace and shard extracted from the server monolith; data type micro-benchmarks added to CI.

### Fixes
- `ENOSPC` and OOM error handling without panicking, startup config validation, graceful shutdown draining, hot-path clone audit, expiry deduplication, and modularized command dispatch.

## 0.3.x (February 2026)

### Features
- Cluster replication (`CLUSTER REPLICATE`, primary-to-replica sync stream, `CLUSTER FAILOVER`) and automatic epoch-based failover.
- Cluster integration in `ember-server`: `MIGRATE`/`RESTORE`, `MOVED`/`ASK` redirects, `nodes.conf` persistence, gossip slot propagation, and `PingReq` relays.
- RESP key/value size limits (512 KB key, 512 MB value), HMAC-SHA256 cluster transport auth (`--cluster-auth-pass`), and `AUTH`.
- `MONITOR`, `SLOWLOG`, `INFO`, `CONFIG GET`/`SET`, `ember-cli cluster` subcommands (`create`, `check`, `reshard`, `rebalance`), install script, `ARCHITECTURE.md`, and Redis compatibility docs.

### Performance
- Zero-alloc RESP parsing, `AHashMap` keyspace, single-lookup `SET NX/XX`, `BufWriter` replication stream, incremental memory tracking, parallel pipeline dispatch, and cached `now_ms()` timestamps.

### Fixes
- Reduced cluster transport frame limit from 64 MB to 10 MB, capped gossip incarnation jumps, removed CLI panics, sanitized OSC escapes in CLI output, used `saturating_add` on auth counters, and enabled `overflow-checks = true` in release profile.

## 0.2.x (February 2026)

### Features
- HNSW vector similarity search (`VADD`, `VSIM`, `VREM`, `VCARD`, `VINFO`, `VADD_BATCH`) and protobuf schema registry (`PROTO.*`).
- gRPC server with Go and Python clients.
- Pub/sub (`SUBSCRIBE`, `UNSUBSCRIBE`, `PUBLISH`, `PSUBSCRIBE`), TLS for server and CLI, AES-256-GCM encryption at rest, and `AUTH`.
- Interactive `ember-cli` (syntax highlighting, autocomplete, inline help, cluster subcommands, built-in benchmark).
- Prometheus `/metrics`, `SLOWLOG`, Dockerfile, Helm chart, CI workflows, and security policy.
- Expanded string, hash, set, and sorted set command coverage (`MGET`/`MSET`/`FLUSHDB`/`SCAN`, `INCR`/`DECR`, `SET NX/XX`, `PERSIST`/`PTTL`/`PEXPIRE`, hash/set/zset commands).

### Performance
- Criterion micro-benchmarks, `--shards` flag, jemalloc global allocator, batched pipeline dispatch, memory overhead reductions, and `memtier_benchmark` / gRPC comparison suites.

### Fixes
- Enforced memory limits on list and sorted set growth; resolved internal security audit findings.

## 0.1.0 (February 3-4, 2026)

### Features
- Hand-rolled RESP3 parser and serializer, Tokio TCP server, and shared-nothing sharded engine with 64-bit FNV-1a routing.
- Core commands (`GET`, `SET`, `DEL`, `EXISTS`, `EXPIRE`, `TTL`) and five data types (string, list, set, hash, sorted set).
- Binary AOF with CRC32 checksums and configurable fsync, point-in-time snapshots, hybrid crash recovery, `BGSAVE`, and `BGREWRITEAOF`.
- Lazy and active expiration, approximate LRU eviction, per-shard memory tracking, and graceful `SIGINT`/`SIGTERM` shutdown.
