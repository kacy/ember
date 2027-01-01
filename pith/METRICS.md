# Ember Rewrite Metrics (Rust vs Pith vs Open-Source Competitors)

Local tracking file on branch `exp/pith-rewrite` comparing Rust Ember (`main` @ `29e76d3f`), Pith Ember (`pith/`), and the open-source competitors benchmarked in [bench/README.md](../bench/README.md) (**Redis 7.4.12** and **Dragonfly 2.2.1** with native `io_uring`).

- **Machine:** AMD Ryzen 9 9950X (16 cores / 32 threads), Linux x86_64
- **Rust toolchain:** `rustc` release profile (`target/release/ember-server`, `target/release/ember-cli` built from `29e76d3f`)
- **Toolchain:** `pith 0.2.20` (`origin/main` `0734d0b5f`, PRs `#1708`–`#1712`, LLVM 23.1.5 `--release`, `PITH_CPU=native`; Phase 1–6 baseline originally measured on `3774fbab`)

---

## 1. Lines of Code (LOC)

### Full Rust Codebase Baseline (`main` @ `29e76d3f`)

| Component | Rust LOC | Notes |
|---|---:|---|
| `crates/ember-core` | 35,018 | Sharded engine, keyspace, all data types, expiry, memory, schema |
| `crates/ember-server` | 29,572 | TCP/TLS/gRPC/HTTP server, connections, ACLs, pubsub, replication, cluster glue |
| `crates/ember-protocol` | 12,157 | RESP3 parser/serializer, slots, 100+ commands + unit tests |
| `crates/ember-persistence` | 10,948 | AOF v2, Snapshot v3, encryption, recovery |
| `crates/ember-cluster` | 9,752 | SWIM gossip, Raft, slot map, failover |
| `crates/ember-client` | 8,105 | Async Rust client SDK |
| `crates/ember-cli` | 7,228 | CLI, REPL, benchmark harness |
| `tests/integration` | 15,366 | End-to-end integration test suite |
| **Total Rust** | **128,146** | (`crates/*/src/**/*.rs` + `tests/integration/**/*.rs`) |

### Phase 1–6 Complete Rewrite Comparison (183 Commands, All 8 Data Types, Persistence + AES-256-GCM, Pub/Sub, Transactions, Blocking Ops, ACLs, TLS/mTLS, Observability, Replication v5, Distributed Clustering, HNSW Vector Search, Protobuf Registry, Native HTTP/2 gRPC, Client SDK & `ember-cli`)

| Subsystem | Rust Equivalent Files | Rust LOC | Pith File(s) | Pith LOC | Reduction |
|---|---|---:|---|---:|---:|
| Hash slots & shard hash | `slots.rs` + `engine.rs::shard_index` | 148 | `pith/slots.pith` | 129 | 1.15× |
| Glob matcher | `glob.rs` | 201 | `pith/glob.pith` | 116 | 1.73× |
| RESP3 parse + serialize + types | `parse.rs` + `serialize.rs` + `types.rs` + `error.rs` | 1,547 | `pith/resp.pith` | 479 | 3.23× |
| Core data structures (`List`/`Hash`/`Set`/`ZSet`/`HLL`/`Bitmap`) | `types/{block_list,list,hash,set,sorted_set,hyperloglog}.rs` + `keyspace/bitmap.rs` | 4,995 | `pith/{list_val,hash_val,set_val,zset,hll,bitmap}.pith` | 2,569 | 1.94× |
| **Vector HNSW & Protobuf Schema Registry** | `types/vector.rs` + `schema.rs` + `keyspace/{vector,proto}.rs` | **3,480** | `pith/{vector,proto_store}.pith` | **1,240** | **2.81×** |
| Command AST, parsers & ACL metadata (183 cmds) | `command/{mod,attributes,parse/*.rs}` | 5,480+ | `pith/command.pith` | 2,393 | 2.29× |
| Keyspace (8 types + listpacks + TTL + memory + LRU + replay + DUMP/RESTORE) | `time.rs` + `memory.rs` + `expiry.rs` + `keyspace/*.rs` | 10,600+ | `pith/keyspace.pith` | 3,433 | 3.09× |
| Persistence, framing, recovery & AES-256-GCM | `ember-persistence/src/**/*.rs` *(excl. `rotate.rs`)* + `shard/persistence.rs` | 13,684 | `pith/{sys,crypto_store,persist_format,persistence}.pith` | 2,410 | 5.68× |
| Pub/Sub, Blocking Pops, WATCH, ACLs & Observability | `pubsub.rs` + `acl.rs` + `slowlog.rs` + `monitor.rs` + `metrics.rs` + `tls.rs` + `session.rs` | 4,710 | `pith/{pubsub,blocking,acl,observability,server_cmds}.pith` | 2,285 | 2.06× |
| Replication v5 & Distributed Clustering | `ember-cluster/src/*.rs` + `server/cluster/*.rs` + `replication.rs` + `exec/cluster.rs` | 11,432 | `pith/{replication,cluster}.pith` | 3,196 | 3.58× |
| **Native HTTP/2 gRPC Server (`ember.proto`)** | `ember-server/src/grpc/**/*.rs` *(excl. prost codegen)* | **3,340** | `pith/grpc_server.pith` | **1,830** | **1.83×** |
| Sharded engine, AOF/repl staging & cross-shard exec | `engine.rs` + `shard/{mod,aof}.rs` + `connection/{route,dispatch,response,exec/*.rs}` | 8,600+ | `pith/engine.pith` | 3,187 | 2.70× |
| TCP + TLS/mTLS server, tx/pubsub loops, cluster fast path & CLI | `server.rs` + `connection/{mod,handler,execute}.rs` + `main.rs` | 6,513 | `pith/server.pith` + `pith/main.pith` | 1,833 | 3.55× |
| **Client SDK (`ember-client`)** | `crates/ember-client/src/**/*.rs` | **8,105** | `pith/client.pith` | **426** | **19.0×** |
| **CLI, REPL, Doctor, Watch, Cluster & Benchmark (`ember-cli`)** | `crates/ember-cli/src/**/*.rs` | **7,228** | `pith/cli_main.pith` | **703** | **10.3×** |
| **Production Rewrite Total (Server + Client SDK + CLI)** | **All 7 Rust crates (`crates/*/src/**/*.rs`)** | **112,780** | **29 Pith files (0 `unsafe`, incl. inline tests & docs)** | **25,997** | **4.34×** |
| **Permanent Integration Test Suite** | `tests/integration/src/*.rs` (14 suites) | **15,366** | `pith/test_*.pith` (9 files + `run_tests.sh`) | **2,496** | **6.16×** |
| **Grand Total (Production + Integration Tests)** | **Full Rust repo (`crates/*/src` + `tests/integration`)** | **128,146** | **38 Pith files (0 `unsafe`)** | **28,493** | **4.50×** |

*(Additional files: `pith/bench_micro.pith` = 123 lines, `pith/run_tests.sh` = 33 lines -> 28,649 lines total in `pith/`. `pith/sys.pith` was deleted after `std.fs` durability/locking landed in PR `#1710`, leaving **0 `unsafe` blocks** across the entire codebase. Phase progression of production LOC: P1 = 2,608; P2 = 9,207; P3 = 12,885; P4 = 16,480; P5 = 20,834; P6 = 26,250; **Post-PR #1712 Zero-Unsafe = 25,997 LOC** across 29 files.)*

---

## 2. Build & Binary Metrics

| Metric | Rust `ember-server` (`--release`, no gRPC/vector) | Rust `ember-cli` (`--release`) | Pith P6 (`3774fbab`) `ember-server` | **Pith Post-PR #1712 `ember-server` (0 `unsafe`, SIMD + gRPC + Proto)** | **Pith Post-PR #1712 `ember-cli`** |
|---|---:|---:|---:|---:|---:|
| Release build time | 72.0 s *(no-enc: 41.4 s)* | ~25 s | 31.89 s | **5.34 s** *(**6.0× faster** than P6; **13.5× faster** than Rust!)* | **2.79 s** *(9.0× faster than Rust)* |
| Release binary size | 8.7 MB | 5.1 MB | 7.9 MB | **8.5 MB** *(incl. SIMD + gRPC + Vector + Proto + TLS)* | **3.3 MB** *(1.55× smaller)* |

---

## 3. Microbenchmarks (Single-Threaded Hot Operations)

Measured with `PITH_CPU=native pith build --release pith/bench_micro.pith`, compared against Rust Ember's Criterion baseline (`bench/README.md`, same Ryzen 9 9950X):

| Benchmark | Rust Criterion (`bench/README.md`) | Pith (`--release`, `PITH_CPU=native`) | Ratio |
|---|---:|---:|---:|
| `parse_request/ping` *(general `Frame` parser)* | 32.2 ns | 72.41 ns | 0.44× *(hot path skips `Frame`)* |
| `parse_request/get` *(general `Frame` parser)* | 48.1 ns | 101.18 ns | 0.48× *(hot path skips `Frame`)* |
| `parse_request/set_64B` *(general `Frame` parser)* | 65.5 ns | 134.73 ns | 0.49× *(hot path skips `Frame`)* |
| `resp3_serialize/simple_ok` | 2.65 ns | **1.84 ns** | **1.44× faster** |
| `resp3_serialize/bulk_64B` | 8.25 ns | **4.06 ns** | **2.03× faster** |
| `keyspace_get/64B` | 12.2 ns | 13.33 ns | 0.92× |
| `keyspace_get_into_resp/64B` *(lookup + RESP3 serialize)* | ~20.5 ns *(12.2 + 8.25)* | **13.11 ns** | **1.56× faster** |
| `keyspace_set_overwrite/64B` | 20.4 ns | **10.77 ns** *(Phase 2)* / **9.79 ns** *(Phase 1)* | **1.89× faster** |

---

## 4. Steady-State `memtier_benchmark` (vs Redis 7.4.12, Dragonfly 2.2.1 `io_uring`, Rust Ember v0.4.10)

4 threads × 12 clients = 48 connections, 5s steady-state per workload, key range `1..1,000,000` (`redislabs/memtier_benchmark:latest`). Competitor rows are taken verbatim from `bench/README.md` (same Ryzen 9 9950X host); Pith Phase 2 (`--shards 16`) was run with the identical container and flags (100% hit rate across all GET/Mixed runs):

| Workload | Redis 7.4.12 (ops/s · p99) | Dragonfly 2.2.1 `io_uring` (ops/s · p99) | Rust Ember v0.4.10 (ops/s · p99) | **Pith Phase 2 `16sh` (ops/s · p99)** |
|---|---:|---:|---:|---:|
| `SET` (64B, P=16) | 2,631,339 · 0.46ms | 3,514,452 · 0.56ms | 3,858,329 · 0.48ms | **7,076,313 · 0.20ms** |
| `GET` (64B, P=16) | 3,070,734 · 0.37ms | 3,872,402 · 0.50ms | 4,142,475 · 0.45ms | **7,596,249 · 0.20ms** |
| `Mixed 1:10` (64B, P=16) | 2,835,394 · 0.39ms | 3,800,631 · 0.52ms | 4,092,826 · 0.45ms | **7,479,273 · 0.22ms** |
| `Mixed 1:1` (64B, P=16) | 2,846,707 · 0.38ms | 3,420,445 · 0.88ms | 4,029,994 · 0.46ms | **7,248,409 · 0.20ms** |
| `SET` (1KB, P=16) | 1,991,063 · 0.53ms | 2,350,309 · 1.01ms | 2,465,345 · 0.97ms | **4,393,093 · 0.31ms** |
| `GET` (1KB, P=16) | 2,136,708 · 0.61ms | 2,590,597 · 0.90ms | 2,947,076 · 0.70ms | **4,539,297 · 0.31ms** |
| `SET` (64B, P=1) | 514,594 · 0.18ms | 616,512 · 0.73ms | 689,381 · 0.62ms | **948,451 · 0.10ms** |
| `GET` (64B, P=1) | 525,678 · 0.18ms | 624,000 · 0.73ms | 695,847 · 0.62ms | **878,963 · 0.10ms** |

---

## 5. End-to-End Throughput (`ember-cli benchmark`, 50 clients)

### Pipeline Depth Sweep (`64B, 50c`)

| Pipeline | Redis 7.4.12 (SET / GET) | Dragonfly 2.2.1 `io_uring` (SET / GET) | Rust Ember `32sh` (`16sh`) | Pith Phase 2 `16sh` | **Pith Phase 2 `64sh`** |
|---|---:|---:|---:|---:|---:|
| `P=1` | 499k / 517k | 727k / 743k | 869k / 879k (`743k / 790k`) | **987k** / 855k | 869k / 792k |
| `P=4` | 1.36M / 1.41M | 2.03M / 2.16M | 2.44M / 2.52M (`2.94M / 3.14M`) | 2.61M / **3.34M** | — |
| `P=16` | 2.21M / 2.43M | 4.26M / 4.88M | 4.72M / 4.97M (`5.27M / 5.25M`) | **7.53M / 7.69M** | **8.04M / 8.40M** |
| `P=64` | 2.78M / 3.10M | 7.74M / 8.83M | 6.71M / 6.13M (`6.95M / 7.58M`) | 11.15M / 11.37M | **13.13M / 14.37M** |
| `P=256` | 2.82M / 3.36M | 12.03M / 14.36M | 1.96M / 3.32M (`7.25M / 7.53M`) | 12.48M / 12.56M | **16.96M / 18.43M** |

### Data Types (`64B, P=16, 1M req, 50c`)

| Command | Redis 7.4.12 | Dragonfly 2.2.1 | Rust Ember | Pith Initial P2 (`16sh`) | **Pith Optimized P2 (`16sh`)** | **Pith Optimized P2 (`64sh`)** |
|---|---:|---:|---:|---:|---:|---:|
| `SET` | 2,213,924 | 4,261,168 | 4,719,379 | 6,968,361 | **7,530,571** | **8,042,840** |
| `GET` | 2,426,409 | 4,877,052 | 4,973,962 | 7,635,977 | **7,690,721** | **8,402,169** |
| `LPUSH` | 1,225,017 | 4,501,339 | 4,695,745 | 4,120,418 | **5,542,548** | **5,887,499** |
| `SADD` | 1,659,411 | 4,548,111 | 4,581,582 | 3,394,637 | **6,430,425** | **7,856,295** |
| `ZADD` | 637,403 | 4,220,970 | 4,104,059 | 2,041,232 | **4,854,221** | **5,285,959** |
| `HSET` | 1,770,383 | 4,673,647 | 4,478,821 | 3,866,234 | **6,216,204** | **7,946,056** |
| `HGET` | 1,984,363 | 4,561,381 | 4,699,263 | 4,392,796 | **7,302,115** | **7,158,522** |

### Payload Sizes & Eviction (`P=16, 50c`, `--shards 16`)

| Workload | Redis 7.4.12 | Dragonfly 2.2.1 | Rust Ember (`bench/README.md`) | **Pith Optimized P2 (`16sh`)** |
|---|---:|---:|---:|---:|
| `3B` SET / GET | 2.42M / 2.79M | 4.68M / 4.90M | 4.74M / 5.06M | **8.43M / 8.71M** |
| `256B` SET / GET | — | — | 4.72M / 4.47M | **7.63M / 7.07M** |
| `1KB` SET / GET | 1.23M / 1.29M | 3.39M / 3.89M | 3.14M / 4.26M | **5.30M / 5.53M** |
| `4KB` SET / GET | — | — | 1.31M / **2.59M** | **1.92M** / 2.42M |
| `16KB` SET / GET | — | — | **390k / 832k** | 331k / 564k *(copy-on-slice `Bytes`)* |
| `64KB` SET / GET | — | — | **81.3k / 98.8k** | 64.9k / 93.9k *(copy-on-slice `Bytes`)* |
| `32MB allkeys-lru` (`256B, P=16`) | — | — | **4.65M** / 4.88M | 4.02M / **7.14M** |
| `32MB allkeys-lru` (`256B, P=1`) | — | — | **874k** SET | 792k SET |

---

## 6. Memory Footprint (`INFO used_memory` & True OS `VmRSS`)

Measured identically on `--shards 16` after pre-populating **100,000 items** per type (`64B` strings, `5-field` hashes, `100k-member` single sorted set):

| Data Type (100k items) | Redis 7.4.12 (`INFO`) | Rust Ember (`INFO` / **OS `VmRSS`**) | Pith Initial P2 (`INFO` / **OS `VmRSS`**) | **Pith Optimized P2 (`INFO` / OS `VmRSS`)** | Total RSS (`Pith` vs `Rust`) |
|---|---:|---:|---:|---:|---|
| **String (64B)** | **157 B/key** | 193 B / 274 B *(40.6 MiB)* | 169 B / 283 B *(31.2 MiB)* | **249 B / 283 B *(31.4 MiB)*** | **22.7% less total RAM** |
| **Hash (5 fields)** | **147 B/key** | 236 B / 388 B *(52.5 MiB)* | 540 B / 2,183 B *(213.1 MiB)* | **268 B / 295 B *(33.0 MiB)*** | **37.1% less total RAM** *(7.4× improvement)* |
| **Sorted Set (100k)** | **97 B/member** | 140 B / 142 B *(29.0 MiB)* | 124 B / 526 B *(55.0 MiB)* | **156 B / 167 B *(20.8 MiB)*** | **28.3% less total RAM** *(3.2× improvement)* |

---

## 6b. Phase 3 Persistence & AES-256-GCM Encryption Benchmarks (Real NVMe `btrfs` Disk)

Head-to-head on identical hardware (Ryzen 9 9950X, 16 shards, real `/dev/mapper/root` `btrfs` NVMe storage — NOT `tmpfs`), `ember-cli benchmark -c 50 -d 64`, comparing **Pith Phase 3** against **Rust Ember v0.4.10** built with `--release --features encryption`:

| Workload (Real `btrfs` NVMe Disk) | Pipeline | Rust Ember v0.4.10 (`SET` / `GET` · p50 · RSS) | **Pith Phase 3 (`SET` / `GET` · p50 · RSS)** | Pith vs Rust |
|---|---:|---:|---:|---:|
| **In-memory** *(regression check)* | `P=16` (1M) | 4.74M / 4.37M · 6µs / 5µs · 47.1 MiB | **6.76M / 7.89M** · 4µs / 4µs · **37.7 MiB** | **+42.7% / +80.5%** |
| **In-memory** *(regression check)* | `P=1` (300k) | 707k / 796k · 51µs / 50µs · 42.0 MiB | **962k / 908k** · 42µs / 42µs · **36.5 MiB** | **+36.1% / +14.1%** |
| **Plain AOF (`everysec`)** | `P=16` (1M) | 3.76M / 5.59M · 9µs / 5µs · 46.2 MiB | **5.94M / 8.21M** · 5µs / 3µs · 58.1 MiB | **+58.1% / +47.0%** |
| **Plain AOF (`everysec`)** | `P=1` (300k) | 776k / 768k · 52µs / 48µs · 43.3 MiB | **1.05M / 1.01M** · 43µs / 38µs · 45.3 MiB | **+35.3% / +31.8%** |
| **AES-256-GCM AOF (`everysec`)** | `P=16` (1M) | 3.42M / 5.68M · 9µs / 6µs · 47.1 MiB | **4.87M / 7.12M** · 5µs / 2µs · 66.1 MiB | **+42.3% / +25.4%** |
| **AES-256-GCM AOF (`everysec`)** | `P=1` (300k) | 738k / 691k · 52µs / 51µs · 42.5 MiB | **973k / 949k** · 44µs / 42µs · 44.5 MiB | **+31.9% / +37.3%** |
| **AES-256-GCM AOF (`always`)** *(real NVMe `fdatasync`)* | `P=16` (50k SET) | 2,942 SET/s · p50 8.97ms · p99 112ms · 29.9 MiB | **76,418 SET/s** · **p50 626µs · p99 1.34ms** · **26.0 MiB** | **26.0× faster** *(84× lower p99)* |

*(Note: On `/tmp` `tmpfs` where `fdatasync` is a ~100ns RAM no-op, Rust's inline `always` loop reaches `3.95M SET/s` vs Pith's channel-fanned `631k SET/s`; on real NVMe storage where `fdatasync` hits flash, Pith's per-pipeline multi-client group-commit flips that to a **26.0× win**. Also note that during 1M-op `P=16` async `everysec` bursts, Pith's temporary peak `VmRSS` reaches `58–66 MiB` vs Rust's `46–47 MiB` due to per-shard 4 MiB async staging buffers.)*

### 100,000-Key Snapshot (`BGSAVE`) & Cold Startup Recovery (Real `btrfs` NVMe, 16 Shards)

| Mode (100k × 64B strings) | Metric | Rust Ember v0.4.10 | **Pith Phase 3** | Notes |
|---|---|---:|---:|---|
| **Plaintext `ESNP` v6** | `BGSAVE` wall time | **16.7 ms** | 25.2 ms | Identical **`10.30 MiB`** on disk |
| **Plaintext `ESNP` v6** | Cold recovery to `PING` | **12.2 ms** | 41.9 ms | Pure-Pith `Crc32Stream` (`#27`) |
| **AES-256-GCM `ESNP` v6** | `BGSAVE` wall time | 36.2 ms | **28.0 ms** | **22.7% faster**; identical **`12.97 MiB`** on disk |
| **AES-256-GCM `ESNP` v6** | Cold recovery to `PING` | **19.3 ms** | 63.6 ms | Per-frame `aead` allocs + software `Crc32Stream` (`#27`, `#28`) |

---

## 6c. Phase 4 Regression & Native TLS 1.3 Benchmarks (`ember-cli`, `16 shards`)

Measured with ALL Phase 4 systems active by default (ACL epoch verification, 10ms `SLOWLOG`, `WATCH` tracker, `BlockingBroker`, `ClientRegistry`, `MonitorBroker`, `PubSubBroker`, 136 commands):

| Workload (`64B`, `16 shards`) | Rust Ember v0.4.10 (`SET` / `GET` · p50 · RSS) | **Pith Phase 4 (`SET` / `GET` · p50 · RSS)** | Pith vs Rust |
|---|---:|---:|---:|
| **In-memory `P=16` (50c, 1M)** | 4.34M / 5.91M · 5µs / 5µs · 46.9 MiB | **7.34M / 8.22M** · 4µs / 3µs · **39.8 MiB** | **+69.1% / +39.0%** |
| **In-memory `P=1` (50c, 300k)** | 606k / 794k · 59µs / 51µs · 40.6 MiB | **1.01M / 945k** · 43µs / 44µs · **37.2 MiB** | **+66.9% / +18.9%** |
| **AES-256-GCM AOF `everysec` + `/metrics` `P=16`** | 3.42M / 5.68M · 9µs / 6µs · 47.1 MiB | **5.19M / 8.08M** · 5µs / 3µs · 55.7 MiB | **+51.6% / +42.3%** |
| **Native TLS 1.3 `P=16` (32c, 300k)** | 4.91M / 4.64M · 4µs / 4µs (`rustls` + `aws-lc`) | **5.12M / 6.83M** · 4µs / 2µs (`std.net.tls`) | **+4.2% / +47.3%** |

---

## 6d. Phase 5 Replication & Cluster Benchmarks (`ember-cli`, `16 shards`, `64B`, `50c`)

Measured with all 164 commands, zero-alloc staged replication (`ShardLog` + coalesced `repl_notify` + coalesced replica `MSG_ACK`), and lock-free 16,384-slot `slot_fast` primary routing active:

| Workload (`64B`, `16 shards`, `50c`) | Rust Ember v0.4.10 (`SET` / `GET` · p99) | **Pith Phase 5 (`SET` / `GET` · p99)** | Pith vs Rust |
|---|---:|---:|---:|
| **Standalone In-Memory `P=16` (1M)** | 4.34M / 5.91M · 17µs / 13µs | **7.49M / 8.63M** · 14µs / 12µs (`21.9 MiB`) | **+72.5% / +45.9%** |
| **Standalone In-Memory `P=1` (200k)** | 606k / 794k · 144µs / 122µs | **980k / 1.06M** · 103µs / 96µs | **+61.7% / +33.6%** |
| **Cluster-Mode Primary `P=16` (500k)** | 4.66M / 4.53M · 21µs / 16µs | **7.66M / 8.20M** · 14µs / 11µs | **+64.3% / +80.8%** |
| **Primary → Live Replica `P=16` (500k, 0 resyncs)** | 2.04M SET (`77µs`) · 4.99M GET (`16µs`) | **5.39M SET (`23µs`) · 8.21M GET (`14µs`)** | **+164% (2.64×) / +64.6%** |
| **End-to-End 500k `SET` + Immediate `WAIT 1`** | `245.1 ms` (`245.0ms` burst + `0.1ms` WAIT) | **`167.3 ms`** (`92.7ms` burst + `74.6ms` WAIT, `500k/500k` offset) | **1.47× faster** |

---

## 6e. Phase 6 Final Benchmarks (Full Server + Native HTTP/2 gRPC + HNSW Vectors + Protobuf + Pith `ember-cli`)

### Zero-Regression Core KV (`16 shards`, `64B`, `50c`, identical Rust `ember-cli` harness)

| Workload | Rust Ember v0.4.10 (`SET` / `GET` · p99 · VmRSS) | **Pith Phase 6 Complete (`SET` / `GET` · p99 · VmRSS)** | Pith vs Rust |
|---|---:|---:|---:|
| **Standalone `P=16` (2M ops)** | 5.42M / 5.80M · 14µs / 13µs · 50.4 MiB | **7.73M / 8.39M** · 13µs / 13µs · **47.8 MiB** | **+42.8% / +44.7%** |
| **Standalone `P=1` (200k ops)** | 781k / 720k · 191µs / 208µs | **978k / 957k** · **95µs / 110µs** | **+25.3% / +33.0%** *(2.0× lower p99)* |
| **Pure-Pith `ember-cli` vs Pith Server (`P=16`, 1M)** | — | **7.84M SET / 11.87M GET** · `p50 3.2µs / 3.0µs` · 0 errs | Matches/exceeds Rust CLI |

### Phase 6 Subsystem Benchmarks (Single Binary — All Built-In, Zero External Dependencies)

| Subsystem & Workload | Measured Result (Pith Phase 6) | Notes |
|---|---|---|
| **Native HTTP/2 gRPC Unary `Set` (`8` h2c clients)** | **`189,921 rps`** | `std.net.grpc.serve_stream`, `ember.v1.EmberCache/Set` |
| **Native HTTP/2 gRPC Unary `Get` (`8` h2c clients)** | **`235,323 rps`** | `std.net.grpc.serve_stream`, `ember.v1.EmberCache/Get` |
| **Native HTTP/2 gRPC Bidi `Pipeline` (`P=16`, `8` clients)** | **`1,401,733 rps`** | Live HTTP/2 bidirectional streaming (`1.40M rps`!) |
| **HNSW Vector Insert (`1,000 × 128D` L2, `M=16 EF=64`)** | **`146.8 ms` (`6,810 vecs/s`)** | Pure-Pith 4-way unrolled HNSW, `BINARY` f32 batch |
| **HNSW Vector `VSIM` top-10 (`1,000 × 128D`, `EF=64`, `1c`)** | **`5,664 QPS` · `p50 172µs` · `p99 247µs`** | **`199/200 (99.5%)` Top-1 recall**, pure Pith (no SIMD/usearch) |
| **Protobuf `PROTO.SET` (schema-validated, `P=16`, `1c`)** | **`426,534 rps`** | Validates wire types & UTF-8 against live `FileDescriptorSet` |
| **Protobuf `PROTO.GETFIELD addr.city` (nested, `P=16`, `1c`)** | **`436,376 rps`** | Zero-copy nested wire traversal via `std.protobuf.Reader` |

---

## 6f. Post-PR `#1708`–`#1712` Upgrade & Zero-`unsafe` Benchmarks (`0734d0b5f`)

After upgrading Ember to adopt Pith `origin/main` (`0734d0b5f`: `std.fs` durability/locking deleting `sys.pith`, `std.math.simd` packed `Float32Buffer` + AVX-512F/AVX2+FMA, `std.bytes` SIMD `popcount_range`/`bitop_*`/`max_u8_array`/`eq_range`/`cmp_range` + zero-copy `Bytes.slice`, `std.net.tcp.read_into`/`write_all_buffer`/`connect_timeout`/`SO_REUSEPORT`, `std.checksum.Crc32Hasher`, `SecretBytes` + stateful `Aes256Gcm`, Swiss-table `Map.scan`/`random_key`/`replace` + fused `Map.pop`, `std.os.cpu_count`, `std.debug.memory_stats`, and `std.protobuf` packed floats):

| Benchmark | Rust Ember (`bench/README.md`) | Pith P6 (`3774fbab`) | **Pith Post-PR #1712 (`0734d0b5f`, 0 `unsafe`)** | Delta vs P6 (vs Rust) |
|---|---:|---:|---:|---|
| **Server LLVM `--release` build** | 72.0 s | 31.89 s | **5.34 s** | **6.0× faster** *(**13.5× faster** than Rust)* |
| **Core KV `P=16` (`16sh, 64B, 2M`)** | 5.42M / 5.80M | 7.73M / 8.39M (`47.8 MiB`) | **7.59M SET / 9.06M GET** (`p99 10µs`, **45.6 MiB**) | **+8.0% GET** *(**+40% SET / +56% GET** vs Rust)* |
| **Core KV `P=256` (`64sh, 64B, 2M`)** | 1.96M / 3.32M *(16sh: 7.25M / 7.53M)* | 16.96M / 18.43M | **17.06M SET / 20.74M GET** (`p99 7µs / 4µs`) | **+12.5% GET — 20.7M rps!** |
| **Pure-Pith `ember-cli` (`16sh, P=16, 1M`)** | — | 7.84M / 11.87M | **9.25M SET / 12.49M GET** (`p50 3.1µs / 2.9µs`) | **+18.0% SET / +5.2% GET** |
| **Payload `4KB` (`16sh, P=16, 50c`)** | 1.31M / 2.59M | 1.92M / 2.42M | **2.28M SET / 3.16M GET** | **+18.6% / +30.4%** *(now **beats Rust on both**!)* |
| **Payload `16KB` (`16sh, P=16, 50c`)** | 390k / 832k | 331k / 564k | **503k SET / 785k GET** | **+52.1% / +39.3%** *(now **beats Rust SET +29%**!)* |
| **Payload `64KB` (`16sh, P=16, 50c`)** | 81.3k / 98.8k | 64.9k / 93.9k | **78.4k SET / 116.2k GET** | **+20.9% / +23.7%** *(now **beats Rust GET +18%**!)* |
| **`32MB allkeys-lru` (`256B, P=16`)** | 4.65M / 4.88M | 4.02M / 7.14M | **4.05M SET / 8.02M GET** | **+12.3% GET** *(**1.64× faster GET** vs Rust)* |
| **`32MB allkeys-lru` (`256B, P=1`)** | 874k SET | 792k SET | **849k SET** | **+7.2%** *(within 2.9% of Rust)* |
| **NVMe 100k Plaintext `SAVE` / Recovery** | 16.7 ms / 12.2 ms | 25.2 ms / 41.9 ms | **21.3 ms / 32.7 ms** | **15.5% / 22.0% faster** |
| **NVMe 100k AES-256-GCM `SAVE` / Recovery** | 36.2 ms / 19.3 ms | 28.0 ms / 63.6 ms | **24.6 ms / 33.8 ms** | **1.88× faster recovery** *(**32% faster SAVE** vs Rust)* |
| **HNSW `1,000 × 128D` L2 Insert (`M=16 EF=64`)** | — | 146.8 ms (`6,810/s`) | **83.9 ms (`11,923 vecs/s`)** *(2× less vec RAM)* | **1.75× faster** *(packed `Float32Buffer` SIMD)* |
| **HNSW `VSIM` top-10 (`1,000 × 128D, EF=64`)** | — | 5,664 QPS (`p99 247µs`, 99.5%) | **15,428 QPS (`p50 63µs, p99 79µs`, 100% recall)** | **2.72× faster** *(**3.1× lower p99**)* |
| **SIMD Bitmap (`64 KiB`) `BITCOUNT` / `BITOP XOR`** | — | scalar table/byte loop | **805 ns (~81 GB/s) / 796 ns (~82 GB/s)** | AVX2/NEON `std.bytes` SIMD |
| **SIMD HLL (`16,384` regs) `PFMERGE`** | — | ~60 µs scalar 6-bit loop | **155 ns (~105 GB/s)** | **~400× faster** (`ByteArray.max_u8_array`) |

---

## 7. Honest Apples-to-Apples Caveats

- **Complete Phase 1–6 feature scope:** Pith implements **183 commands**, all **8 data types** (`String`/Bitmap, `List`, `Hash`, `Set`, `Sorted Set`, `HyperLogLog`, `VectorSet` HNSW, `Proto`), plaintext & AES-256-GCM persistence with full Rust `ESNP`/`EAOF` wire interop (including `SNAP_TYPE_PROTO=5`, `SNAP_TYPE_VECTOR=6`, `TAG_VADD=25`, `TAG_PROTO_SET=23`, `TAG_PROTO_REGISTER=24`), Pub/Sub, `MULTI`/`EXEC`/`WATCH`, blocking pops, ACLs/Auth, native TLS 1.3/mTLS, `SLOWLOG`/`MONITOR`/`CLIENT`/Prometheus `/metrics`, **byte-for-byte Rust Ember v5 replication**, 16,384-slot SWIM-gossip distributed clustering with automatic failover, **native HTTP/2 gRPC (`proto/ember/v1/ember.proto` — unary, streaming `Subscribe`, bidi `Pipeline`)**, the pure-Pith **`EmberClient` SDK**, and the standalone **`ember-cli` binary** (one-shot, REPL, batch, `doctor`, `watch`, `cluster`, pipelined `benchmark`).
- **Minor items intentionally scoped out or differing from Rust:**
  - Offline key rotation CLI (`rotate.rs`) is not ported (Pith refuses startup safely if `.rotate-commit.journal` is present).
  - SWIM UDP gossip uses Pith's compact `"ECGP"` framing rather than Rust's internal gossip framing (while TCP Replication v5 is 100% cross-binary Rust ↔ Pith compatible and verified live).
  - Pure-Pith HNSW vector search now uses packed `std.math.simd.Float32Buffer` (`4 B/dim`) + runtime-dispatched AVX-512F/AVX2+FMA/NEON kernels (`#34` closed); `F16`/`I8` quantization parameters remain stored as metadata while vectors execute in SIMD `f32`.
  - `ember-client` covers core RESP3 TCP/TLS/pipelined operations in 430 LOC (vs Rust's 8,105 LOC which also includes cluster-aware smart slot routing and typed gRPC client wrappers).
- **Remaining Pith language/runtime items** (28/34 closed, 6/34 partial in `pith/personal/language-limitations.md`):
  - **Closed in PRs `#1708`–`#1712`:** POSIX durability/locking (`sys.pith` deleted — **0 `unsafe`**!), `std.os.cpu_count`, `std.debug.memory_stats`, `tcp.read_into`/`write_all_buffer`/`connect_timeout`/`SO_REUSEPORT`, zero-copy `Bytes.slice`, hardware `Crc32Hasher`, `SecretBytes` + stateful `Aes256Gcm`, SIMD `std.math.simd` + `std.bytes` bitwise/popcount/`max_u8`, Swiss-table `Map.scan`/`random_key`/`replace` + fused `Map.pop`, `std.bytes.{eq_range,cmp_range}`, `std.binary` float codecs, `std.protobuf` packed floats, and the 6× LLVM `--release` compile-time speedup (`31.89s` → `5.34s`).
  - **Still partial / minor remaining items:**
    - Continuous-eviction `allkeys-lru` `SET` (`4.05M` vs Rust `4.65M`) keeps a compact `lru_keys`/`lru_entries` array because `Map.sample_keys(16)` on `Map[Bytes, V]` currently converts keys via `.map(bytes_from_string_utf8)` and requires re-probing values.
    - `PITH_CHECK_COUNTS=1` borrow verifier false positive in `zset$SortedSet.score` is fixed (`#23`), leaving 2 benign warnings (`keyspace$Keyspace.zmscore`, `pubsub$PubSubBroker.numsub`; 0 UAF under `PITH_QUARANTINE=1`).
    - Ordered `BTree`/`OrderedMap` (`#7`), compile-time `size_of[T]()` (`#11`), and worker-pinned task affinity (`#3`) remain open.

---

## 8. Safety & Verification Checklist (Post-PR #1712 Zero-`unsafe` Release)

- [x] `pith fmt --check pith/*.pith` — clean (all 39 files)
- [x] `pith check --json pith/main.pith`, `pith/cli_main.pith`, and all `pith/test_*.pith` — 0 errors
- [x] `pith lint --json pith/*.pith` — 0 warnings across all 39 files (`E300`–`E312` concurrency, lock-order, blocking-under-lock, and cycle checks clean)
- [x] `pith doc --check pith/*.pith` — 100% of `pub` items documented across all 39 files
- [x] `./pith/run_tests.sh` (`PITH_QUARANTINE=1 pith test --json`) — **74/74 tests pass across 36 test modules (42 inline unit tests + 32 multi-scenario live integration tests covering all 14 Rust `tests/integration/src/*.rs` suites; 0 UAFs)**
- [x] `PITH_CHECK_COUNTS=1 pith build` — Server: **`3,485 balanced, 0 unbalanced, 0 undecided`**; CLI: **`1,557 balanced, 0 unbalanced, 0 undecided`**
- [x] **Zero `unsafe` across the entire codebase (`pith/sys.pith` deleted!)**; master keys, derived per-file HKDF subkeys, and `ClusterSecret` stored in `std.crypto.secret.SecretBytes` (zeroize-on-drop) with constant-time verification and stateful pre-expanded `Aes256Gcm`
- [x] **3 real bugs caught & fixed by the permanent integration suite:**
  1. `pith/server.pith`: `SLOWLOG RESET` no longer logs itself when `slowlog-log-slower-than = 0`.
  2. `pith/proto_store.pith`: `validate_wire_bytes` now rejects illegal Protobuf field number `0`.
  3. `pith/engine.pith`: `RENAME`, `COPY`, and `SORT ... STORE` now wake blocked `BLPOP`/`BRPOP`/`BZPOPMIN`/`BZPOPMAX` waiters on the destination key.
- [x] Additional cross-binary & chaos verification: plaintext & AES-256-GCM Rust ↔ Pith persistence interop, live Rust Primary → Pith Replica v5 interop, 5-node distributed cluster + `SIGKILL` failover, and standalone Pith `ember-cli` (`doctor`, `cluster`, `benchmark`).
