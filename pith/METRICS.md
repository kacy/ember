# Ember Rewrite Metrics (Rust vs Pith)

Local tracking file on branch `exp/pith-rewrite` comparing Rust Ember (`main` @ `29e76d3f`) against the Pith Phase 1 rewrite (`pith/`).

- **Machine:** AMD Ryzen 9 9950X (16 cores / 32 threads), Linux x86_64
- **Rust toolchain:** `rustc` release profile (`target/release/ember-server`, `target/release/ember-cli` built from `29e76d3f`)
- **Pith toolchain:** `pith 0.2.20` (`origin/main` `3774fbab`, LLVM 23.1.5 `--release`, `PITH_CPU=native`)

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

### Phase 1 Apples-to-Apples Subsystem Comparison (Core RESP3 + Sharded String KV Server)

| Subsystem | Rust Files | Rust LOC | Pith File(s) | Pith LOC | Reduction |
|---|---|---:|---|---:|---:|
| Hash slots & shard hash | `slots.rs` + `engine.rs::shard_index` | 148 | `pith/slots.pith` | 129 | 1.15× |
| RESP3 parse + serialize + types | `parse.rs` + `serialize.rs` + `types.rs` + `error.rs` | 1,547 | `pith/resp.pith` | 479 | 3.23× |
| Core command enum + parse | `command/{mod,parse/mod,parse/strings,parse/keys,parse/server}.rs` | 2,643 | `pith/command.pith` | 361 | 7.32× |
| Keyspace (String + TTL + Memory + Expiry) | `time.rs` + `memory.rs` + `expiry.rs` + `keyspace/{mod,string,ttl,keys}.rs` | 4,465 | `pith/keyspace.pith` | 719 | 6.21× |
| Sharded engine & routing | `engine.rs` + `shard/mod.rs` + `connection/{route,dispatch,response}.rs` | 4,771 | `pith/engine.pith` | 398 | 11.99× |
| TCP server + connection loop + CLI | `server.rs` + `connection/{mod,execute}.rs` + `main.rs` | 4,941 | `pith/server.pith` + `pith/main.pith` | 522 | 9.47× |
| **Phase 1 Total** | **26 Rust files** | **18,500** | **7 Pith files (incl. tests & docs)** | **2,608** | **7.09×** |

*(Additional file: `pith/bench_micro.pith` = 121 lines. Note: Rust's `command/mod.rs`, `keyspace/mod.rs`, `shard/mod.rs`, and `server.rs` also include Phase 2+ types/subsystems, so the true full-parity ratio will be tracked as Phases 2–6 land; the largest structural win is replacing ~4,500 LOC of async shard-actor channel/oneshot/batch-dispatch plumbing with Pith's compile-time `Shard.mu` guard locks in 398 LOC.)*

---

## 2. Build & Binary Metrics

| Metric | Rust `ember-server` (`--release`) | Pith `ember` (`--release`, `PITH_CPU=native`) | Delta |
|---|---:|---:|---:|
| Release build time | 41.38 s | **0.74 s** | **55.9× faster** |
| Release binary size | 8.7 MB | **1.2 MB** | **7.25× smaller** |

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
| `keyspace_get_into_resp/64B` *(lookup + RESP3 serialize)* | ~20.5 ns *(12.2 + 8.25)* | **13.03 ns** | **1.57× faster** |
| `keyspace_set_overwrite/64B` | 20.4 ns | **9.79 ns** | **2.08× faster** |

---

## 4. End-to-End Throughput & Latency (`ember-cli benchmark`)

Measured sequentially (one server at a time) on `127.0.0.1:16379` using `./target/release/ember-cli benchmark -c 50 -d 64 --keyspace 100000 -t set,get` (`300k` ops at `P=1`, `600k` at `P=4`, `1.5M` at `P=16`, `2.0M` at `P=64`/`P=256`; verified `200,000/200,000` `keyspace_hits` and `0` misses).

### Default Shards (`--shards 16`, matching 16-core Ryzen 9 9950X)

| Workload | Rust `ember-server` (`--shards 16`) | Pith `ember` (`--shards 16`) | Speedup |
|---|---:|---:|---:|
| `P=1` SET | 743k rps (`p50 53µs`, `p99 197µs`) | **987k rps** (`p50 42µs`, `p99 129µs`) | **1.33×** |
| `P=1` GET | 790k rps (`p50 50µs`, `p99 149µs`) | **855k rps** (`p50 42µs`, `p99 117µs`) | **1.08×** |
| `P=4` SET | **2.94M rps** (`p50 12µs`, `p99 31µs`) | 2.61M rps (`p50 13µs`, `p99 40µs`) | 0.89× |
| `P=4` GET | 3.14M rps (`p50 12µs`, `p99 27µs`) | **3.34M rps** (`p50 11µs`, `p99 42µs`) | **1.06×** |
| `P=16` SET | 5.27M rps (`p50 5µs`, `p99 15µs`) | **6.84M rps** (`p50 4µs`, `p99 16µs`) | **1.30×** |
| `P=16` GET | 5.25M rps (`p50 5µs`, `p99 14µs`) | **7.34M rps** (`p50 4µs`, `p99 15µs`) | **1.40×** |
| `P=64` SET | 6.95M rps (`p50 4µs`, `p99 13µs`) | **10.94M rps** (`p50 2µs`, `p99 9µs`) | **1.57×** |
| `P=64` GET | 7.58M rps (`p50 3µs`, `p99 10µs`) | **11.43M rps** (`p50 2µs`, `p99 9µs`) | **1.51×** |
| `P=256` SET | 7.25M rps (`p50 4µs`, `p99 9µs`) | **12.41M rps** (`p50 2µs`, `p99 7µs`) | **1.71×** |
| `P=256` GET | 7.53M rps (`p50 3µs`, `p99 18µs`) | **13.24M rps** (`p50 2µs`, `p99 6µs`) | **1.76×** |

### Peak-Tuned Shards (Rust Peak `--shards 8` vs Pith Peak `--shards 64`)

Rust's actor-per-shard model peaks at `--shards 8` and degrades at `--shards 64` (`3.31M SET / 2.52M GET` at `P=256`) due to cross-thread channel wakeup overhead. Pith's compile-time-guarded striped mutexes (`Shard.mu`) have zero actor-thread wakeup cost and scale cleanly to `--shards 64`:

| Workload | Rust Peak (`--shards 8`) | Pith Peak (`--shards 64`) | Peak Ratio |
|---|---:|---:|---:|
| `P=1` SET / GET | **1.00M** / **915k** (`p99 90µs / 89µs`) | 869k / 792k *(987k / 855k at 16sh)* | 0.98× / 0.93× |
| `P=16` SET / GET | 6.69M / 5.65M (`p99 12µs / 15µs`) | **7.03M** / **7.12M** (`p99 13µs / 14µs`) | **1.05× / 1.26×** |
| `P=64` SET / GET | 7.86M / 9.99M (`p99 8µs / 7µs`) | **13.13M** / **14.37M** (`p50 1µs`, `p99 10µs / 8µs`) | **1.67× / 1.44×** |
| `P=256` SET / GET | *(7.25M / 7.53M at 16sh)* | **16.96M** / **18.43M** (`p50 1µs`, `p99 5µs / 5µs`) | **2.34× / 2.45×** |

---

## 5. Memory Footprint (`VmRSS`)

Measured via `/proc/$PID/status` (`VmRSS`) on `--shards 16` after pre-populating **100,000 unique × 64B keys** (`DBSIZE = 100000`) with a single client:

| Workload | Rust `ember-server` (`jemalloc`) | Pith `ember` (`glibc malloc`) | Delta |
|---|---:|---:|---:|
| Idle startup `VmRSS` | 15,512 KiB (15.1 MiB) | **4,732 KiB (4.6 MiB)** | **3.28× less idle RAM** |
| Loaded `VmRSS` (100,000 × 64B keys) | 40,124 KiB (39.2 MiB) | **29,444 KiB (28.8 MiB)** | **26.6% less total RAM** |
| Net delta for 100k keys (B/key) | 24,612 KiB (**252 B/key**) | 24,712 KiB (**253 B/key**) | ~0% *(identical per-key overhead)* |

---

## 6. Safety & Verification Checklist

- [x] `pith fmt --check pith/*.pith` — clean
- [x] `pith check --json pith/main.pith` — 0 errors
- [x] `pith lint --json pith/*.pith` — 0 warnings (`E300`–`E312` clean)
- [x] `pith doc --check pith/slots.pith ... pith/main.pith` — all `pub` items documented
- [x] `pith test --json` — 16/16 unit & TCP integration tests pass
- [x] `PITH_CHECK_COUNTS=1 pith build` — `631 balanced, 0 unbalanced, 0 undecided`
- [x] `PITH_QUARANTINE=1` test runs (`keyspace.pith`, `server.pith`) — 0 UAFs
- [x] `ember-cli` native RESP3 interop (`PING`, `SET EX`, `GET`, `TTL`, `APPEND`, `STRLEN`, `INCR`, `INCRBY`, `MGET`, `EXISTS`, `DEL`, `DBSIZE`, `INFO`) — all pass
- [ ] `PITH_INLINE_MAPS=trace` on `main.pith` — blocked by compiler findings `#12a`/`#12b` logged in `pith/personal/language-limitations.md` (worked around via mutable in-place `KvEntry`, which also beat immutable inline overwrite by 2.6× via single-probe mutation)
