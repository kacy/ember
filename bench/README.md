# Benchmarks

Performance benchmarks comparing Ember against Redis, Dragonfly, ChromaDB, pgvector, and Qdrant.

## Test environment

All head-to-head results below were measured on the same machine with one server running at a time and no background contention:

| Component | Configuration |
|-----------|---------------|
| Hardware | AMD Ryzen 9 9950X (16 cores / 32 threads), Linux 7.3 |
| Ember | v0.4.10 (`cargo build --release -p ember-server --features jemalloc,vector,grpc,protobuf,encryption`) |
| Redis | v7.4.12 (`jemalloc-5.3.0`, `--save "" --appendonly no`) |
| Dragonfly | v2.2.1 (native `io_uring`, 32 I/O threads, `--dbfilename ""`) |
| Vector databases | ChromaDB (`chromadb/chroma:latest`), pgvector (PostgreSQL 18, `shared_buffers=256MB`, `maintenance_work_mem=256MB`), Qdrant v1.20.4 |
| Clients | `memtier_benchmark` v2.6.2 (5s steady-state per test), `ember-cli benchmark`, Python 3 (`redis-py`, `ember-py`, `chromadb`, `psycopg2`, `qdrant-client`) |
| Networking | Competitor containers run under rootless Podman with `--network=host` (direct host loopback, no bridge NAT overhead) |

## Throughput and latency (Ember vs Redis vs Dragonfly)

### `memtier_benchmark` (4 threads x 12 clients = 48 connections, 5s steady-state)

Ember outperforms both Redis 7.4.12 and Dragonfly 2.2.1 (`io_uring`) across all 8 workloads:

| Workload | Ember (ops/s) | Ember p99 | Redis (ops/s) | Redis p99 | Dragonfly (ops/s) | Dragonfly p99 |
|----------|--------------:|----------:|--------------:|----------:|------------------:|--------------:|
| SET (64B, P=16) | **3,858,329** | 0.48ms | 2,631,339 | **0.46ms** | 3,514,452 | 0.56ms |
| GET (64B, P=16) | **4,142,475** | 0.45ms | 3,070,734 | **0.37ms** | 3,872,402 | 0.50ms |
| Mixed 1:10 (64B, P=16) | **4,092,826** | 0.45ms | 2,835,394 | **0.39ms** | 3,800,631 | 0.52ms |
| Mixed 1:1 (64B, P=16) | **4,029,994** | 0.46ms | 2,846,707 | **0.38ms** | 3,420,445 | 0.88ms |
| SET (1KB, P=16) | **2,465,345** | 0.97ms | 1,991,063 | **0.53ms** | 2,350,309 | 1.01ms |
| GET (1KB, P=16) | **2,947,076** | 0.70ms | 2,136,708 | **0.61ms** | 2,590,597 | 0.90ms |
| SET (64B, P=1) | **689,381** | 0.62ms | 514,594 | **0.18ms** | 616,512 | 0.73ms |
| GET (64B, P=1) | **695,847** | 0.62ms | 525,678 | **0.18ms** | 624,000 | 0.73ms |

### `ember-cli benchmark` (50 clients, 2M req P>=16, 1M req P=4 and 1KB, 500k req P=1)

| Test | Ember | Redis | Dragonfly |
|------|------:|------:|----------:|
| SET (3B, P=16) | **4,736,295** | 2,423,658 | 4,684,840 |
| GET (3B, P=16) | **5,058,192** | 2,789,230 | 4,895,357 |
| SET (64B, P=16) | **4,719,379** | 2,213,924 | 4,261,168 |
| GET (64B, P=16) | **4,973,962** | 2,426,409 | 4,877,052 |
| SET (1KB, P=16) | 3,135,654 | 1,228,588 | **3,391,084** |
| GET (1KB, P=16) | **4,261,280** | 1,292,452 | 3,888,566 |
| SET (64B, P=1) | **869,152** | 499,352 | 727,070 |
| GET (64B, P=1) | **879,489** | 517,390 | 743,277 |

Redis 7's `redis-benchmark` uses a 250ms timer loop that clips throughput above roughly 1 to 2M ops/sec on fast multi-core CPUs, so these runs use steady-state `memtier_benchmark` and `ember-cli benchmark`.

### Summary vs Redis and Dragonfly (64B, P=16)

| Benchmark | SET vs Redis | GET vs Redis | SET vs Dragonfly | GET vs Dragonfly |
|-----------|-------------:|-------------:|-----------------:|-----------------:|
| `memtier_benchmark` (48c, 5s) | **1.47x** | **1.35x** | **1.10x** | **1.07x** |
| `ember-cli benchmark` (50c, 32 shards) | **2.13x** | **2.05x** | **1.11x** | **1.02x** |
| `ember-cli benchmark` (50c, 8 shards) | **3.14x** | **2.77x** | **1.63x** | **1.38x** |

Ember is a smaller, narrower project than Redis and Dragonfly, which have years of operational history and broader command sets. In particular, Dragonfly includes capabilities that Ember does not:

- Full Redis API compatibility (200+ commands vs Ember's 183 top-level commands, 223 with subcommands).
- Dashtable memory management for lower memory usage.
- Lua scripting, streams, and modules.
- Higher throughput at deep pipelines (P>=64 with `io_uring`, shown in the pipeline sweep below).

## Pipeline and shard scaling

### Pipeline depth sweep (`ember-cli benchmark`, 64B, 50 clients)

| Pipeline | Ember SET | Ember GET | Redis SET | Redis GET | Dragonfly SET | Dragonfly GET |
|----------|----------:|----------:|----------:|----------:|--------------:|--------------:|
| P=1 | **869,152** | **879,489** | 499,352 | 517,390 | 727,070 | 743,277 |
| P=4 | **2,443,810** | **2,522,590** | 1,356,733 | 1,413,542 | 2,025,146 | 2,163,690 |
| P=16 | **4,719,379** | **4,973,962** | 2,213,924 | 2,426,409 | 4,261,168 | 4,877,052 |
| P=64 | 6,709,382 | 6,133,777 | 2,775,947 | 3,098,767 | **7,743,020** | **8,830,593** |
| P=256 | 1,963,320 | 3,318,881 | 2,822,826 | 3,357,993 | **12,027,563** | **14,357,771** |

Ember leads at typical application pipeline depths (P=1 through P=16). At P=64 to P=256, Dragonfly's `io_uring` proactors pull ahead, while Ember's 32-shard fan-out hits channel-batching overhead at P=256.

### Shard scaling (`ember-cli benchmark`, 64B, P=16, 2M req, 50 clients)

| Shards | SET (ops/s) | GET (ops/s) | SET p99 | GET p99 | vs 1 shard |
|-------:|------------:|------------:|--------:|--------:|-----------:|
| 1 | 1,797,106 | 1,971,991 | 35µs | 30µs | 1.0x |
| 4 | 4,972,747 | 4,997,282 | 16µs | 15µs | 2.8x |
| 8 | **6,957,523** | **6,730,192** | **11µs** | **11µs** | **3.9x** |
| 16 | 4,296,256 | 6,118,739 | 16µs | 13µs | 2.4x to 3.1x |
| 32 (default) | 4,780,221 | 5,061,629 | 30µs | 31µs | 2.7x |

On a dual-CCD Ryzen 9 9950X (8 physical cores per CCD), `--shards 8` peaks near 7M ops/sec with 11µs p99 because all shard threads stay inside one L3 cache domain without cross-CCD or SMT contention against the benchmark client.

## Data type throughput and transactions

### Data types (`ember-cli benchmark`, 64B, P=16, 1M req, 50 clients)

Each data-type workload uses its own key prefix (`key:`, `list:`, `set:`, `zset:`, `hash:`):

| Command | Ember | Redis | Dragonfly | Ember vs Redis |
|---------|------:|------:|----------:|---------------:|
| SET | **4,719,379** | 2,213,924 | 4,261,168 | 2.1x |
| GET | **4,973,962** | 2,426,409 | 4,877,052 | 2.0x |
| LPUSH | **4,695,745** | 1,225,017 | 4,501,339 | 3.8x |
| SADD | **4,581,582** | 1,659,411 | 4,548,111 | 2.8x |
| ZADD | 4,104,059 | 637,403 | **4,220,970** | 6.4x |
| HSET | 4,478,821 | 1,770,383 | **4,673,647** | 2.5x |
| HGET | **4,699,263** | 1,984,363 | 4,561,381 | 2.4x |

### Transaction overhead (`ember-cli benchmark -t set,multi`, 200k req, 50 clients, P=1, 64B)

| Test | Ember | Redis | Dragonfly |
|------|------:|------:|----------:|
| Bare SET (P=1) | **923,318** | 485,496 | 713,575 |
| MULTI/SET/EXEC (P=1) | **864,252** | 387,822 | 642,213 |
| Overhead | **6.4%** | 20.1% | 10.0% |

Ember runs 2.2x faster than Redis and 1.35x faster than Dragonfly on pipelined `MULTI`/`SET`/`EXEC` transactions at P=1.

## Persistence and encryption at rest

AOF with `appendfsync everysec` (`ember-cli benchmark`, 64B, 50 clients, 1M req at P=16, 300k req at P=1):

| Mode | SET P=16 | GET P=16 | SET vs no persistence | SET P=1 | GET P=1 |
|------|---------:|---------:|----------------------:|--------:|--------:|
| Ember (no persistence) | **4,710,689** | **5,172,318** | 100% | **876,680** | 884,591 |
| Ember (plaintext AOF `everysec`) | **4,576,108** | 4,900,912 | 97.1% (-2.9%) | 873,151 | **894,592** |
| Ember (AES-256-GCM encrypted AOF) | **4,417,554** | 4,983,848 | 93.8% (-3.5% vs plain AOF) | 837,149 | 891,185 |
| Redis (no persistence) | 2,198,434 | 2,393,196 | 100% | - | - |
| Redis (plaintext AOF `everysec`) | 1,194,195 | 2,361,768 | 54.3% (-45.7%) | - | - |

Ember's per-shard AOF with direct `pending` buffer encoding and in-place AES-256-GCM encryption adds 3.5% overhead over plaintext AOF at P=16 (with 0% impact on GET) and runs 3.7x faster than Redis with plaintext AOF.

## Memory usage

Per-item memory overhead measured via `INFO memory` delta divided by key or member count (1M random 64B string writes producing roughly 632k unique keys, 100k 5-field hashes, 100k sorted-set members, and 100k 128-dim vectors):

| Data type | Ember | Redis 7.4.12 |
|-----------|------:|-------------:|
| String (64B) | 200 B/key | **157 B/key** |
| Hash (5 fields) | 235 B/key | **147 B/key** |
| Sorted set | 115 B/member | **97 B/member** |
| Vector (128-dim, cosine, M=16) | 853 B/vector | - |

Redis uses less memory for small strings and hashes because of its compact `listpack` and `embstr` encodings and single-threaded table layout. Ember stores per-entry metadata (expiry, LRU timestamp, cached size) across 32 shard tables.

## Vector similarity

Ember vs ChromaDB vs pgvector (PostgreSQL 18) vs Qdrant v1.20.4. All systems were tested with 100k random 128-dim unit vectors, cosine metric, k=10 kNN search, and HNSW parameters `M=16`, `ef_construction=64`. Memory was measured with all 100k vectors and the HNSW index loaded in RAM (`--keep-data`, before teardown).

| Metric | Ember (1 key, gRPC) | Ember (1 key, RESP p=4) | Ember (8 shards, RESP) | Ember (16 shards, RESP) | ChromaDB | pgvector (pg18) | Qdrant v1.20.4 |
|--------|--------------------:|------------------------:|-----------------------:|------------------------:|---------:|----------------:|---------------:|
| Insert (vectors/sec) | 7,640 | 7,118 | 16,410 | 20,994 | 14,552 | 388 *(376 w/ idx)* | **41,327** |
| Query (queries/sec) | **4,066** | 3,434 | 763 | 539 | 1,271 | 1,939 | 670 |
| Query p50 (ms) | **0.241** | 0.287 | 1.251 | 1.821 | 0.793 | 0.500 | 1.511 |
| Query p99 (ms) | **0.345** | 0.373 | 2.082 | 2.413 | 1.114 | 0.739 | 1.983 |
| Loaded memory (MB) | **112 MB** | **111 MB** | 118 MB | 131 MB | 159 MB | 194 MB | 1,106 MB |

Single-key Ember over gRPC reaches 4,066 queries/sec (0.345ms p99), which is 2.1x faster than pgvector, 3.2x faster than ChromaDB, and 6.1x faster than Qdrant. Holding all 100k 128-dim vectors and the HNSW index takes 111 to 112 MB RSS, which is 1.4x less than ChromaDB, 1.7x less than pgvector, and roughly 10x less than Qdrant (1.11 GB).

Sharding vectors across 8 to 16 keys parallelizes HNSW graph construction across CPU cores (increasing insert throughput from 7.1k to 21.0k vectors/sec) at the cost of client-side fan-out latency on full-dataset queries. Qdrant's 41.3k vectors/sec insert throughput reflects asynchronous background HNSW segment indexing, while pgvector builds its HNSW index after inserts (adding an 8.6s index build on top of row inserts). On SIFT1M (1M 128-dim vectors, 10k queries, same `M=16, ef_construction=64` parameters), Ember achieves 0.9339 recall@10.

## gRPC vs RESP3, pub/sub, protobuf, and stress

### gRPC vs RESP3 (`bench/bench-grpc.py`, 100k req, 64B, Python clients)

| Test | ops/sec | p50 (ms) | p99 (ms) |
|------|--------:|---------:|---------:|
| RESP3 SET (sequential) | 47,628 | 0.021 | 0.028 |
| RESP3 GET (sequential) | 53,730 | 0.019 | 0.023 |
| RESP3 SET (pipelined, batch=100) | 194,830 | 0.005 | 0.006 |
| RESP3 GET (pipelined, batch=100) | **281,934** | 0.004 | 0.004 |
| gRPC SET (unary) | 23,514 | 0.041 | 0.064 |
| gRPC GET (unary) | 23,782 | 0.041 | 0.059 |

### Pub/sub fan-out (`bench/bench-pubsub.py`, 10k msgs)

| Test | Pub msg/s | Fan-out msg/s | p99 (ms) |
|------|----------:|--------------:|---------:|
| 1 sub, 64B, SUBSCRIBE | 28,837 | 28,837 | 0.081 |
| 10 sub, 64B, SUBSCRIBE | 7,465 | 74,651 | 0.739 |
| 100 sub, 64B, SUBSCRIBE | 766 | 76,574 | 9.547 |
| 1 sub, 1KB, SUBSCRIBE | 29,663 | 29,663 | 0.078 |
| 10 sub, 1KB, SUBSCRIBE | 7,065 | 70,649 | 0.803 |
| 100 sub, 1KB, SUBSCRIBE | 724 | 72,404 | 10.420 |
| 10 sub, 64B, PSUBSCRIBE | 7,935 | 79,351 | 0.719 |
| 100 sub, 64B, PSUBSCRIBE | 737 | 73,675 | 10.145 |

### Protobuf storage overhead (`bench/bench-proto.py`, 100k req, 28B `bench.User`)

| Test | ops/sec | p50 (ms) | p99 (ms) |
|------|--------:|---------:|---------:|
| Raw SET | 48,847 | 0.021 | 0.025 |
| PROTO.SET | 51,982 | 0.020 | 0.024 |
| Raw GET | 53,135 | 0.019 | 0.024 |
| PROTO.GET | 51,888 | 0.020 | 0.024 |
| PROTO.GETFIELD | 51,962 | 0.020 | 0.024 |
| PROTO.SETFIELD | 48,827 | 0.021 | 0.025 |

### Large values, eviction, and connection storm (`ember-cli benchmark`, P=16, 50 clients)

| Test | SET (ops/sec) | GET (ops/sec) |
|------|--------------:|--------------:|
| 64B (P=16) | 4,546,290 | 5,147,491 |
| 256B (P=16) | 4,723,758 | 4,470,724 |
| 1KB (P=16) | 3,043,479 | 4,311,196 |
| 4KB (P=16) | 1,310,432 | 2,594,215 |
| 16KB (P=16) | 389,894 | 832,094 |
| 64KB (P=16) | 81,260 | 98,815 |
| 32MB `allkeys-lru` eviction (256B, P=16) | 4,648,718 | 4,878,873 |
| 32MB `allkeys-lru` eviction (256B, P=1) | 873,573 | - |
| 100 / 500 / 1,000 clients SET (64B, P=16) | 4.00M / 1.19M / 1.20M | - |

## Criterion microbenchmarks

Measured with `cargo bench -p ember-protocol` and `cargo bench -p emberkv-core` against a saved Criterion baseline (`--baseline before`):

| Benchmark | Before | After | Change |
|-----------|-------:|------:|-------:|
| `resp3_parse/ping` | 30.71 ns | 30.72 ns | -0.2% |
| `resp3_parse/get` | 49.93 ns | 49.81 ns | -0.2% |
| `resp3_parse/set_64B` | 69.61 ns | **68.58 ns** | **-1.6%** |
| `resp3_parse/set_1KB` | 72.33 ns | 72.65 ns | +0.5% |
| `parse_request/ping` | - | 32.22 ns | new |
| `parse_request/get` | - | 48.12 ns | new |
| `parse_request/set_64B` | - | 65.51 ns | new |
| `parse_request/set_1KB` | - | 68.82 ns | new |
| `resp3_serialize/simple_ok` | 2.66 ns | 2.65 ns | -0.4% |
| `resp3_serialize/bulk_64B` | 10.75 ns | **8.25 ns** | **-23.3%** |
| `resp3_serialize/bulk_1KB` | 16.48 ns | **12.31 ns** | **-25.3%** |
| `command_from_frame/get` | 39.47 ns | **34.27 ns** | **-13.4%** |
| `command_from_frame/set_64B` | 63.45 ns | **48.40 ns** | **-23.7%** |
| `keyspace_get/64B` | 13.36 ns | **12.17 ns** | **-8.9%** |
| `keyspace_get/16384B` | 13.35 ns | **12.19 ns** | **-8.7%** |
| `keyspace_set_overwrite/64B` | 60.23 ns | **20.35 ns** | **-66.2%** |
| `keyspace_set_overwrite/16384B` | 60.77 ns | **20.43 ns** | **-66.4%** |
| `keyspace_set_with_expiry/64B_with_ttl` | 94.13 ns | **55.17 ns** | **-41.3%** |
| `keyspace_mixed_50_50` | 55.97 ns | **39.78 ns** | **-28.9%** |
| `memory_entry_size/64B_string` | 904 ps | 910 ps | +1.0% |
| `engine/route_get` | 2.99 µs | 2.77 µs | -3.0% |
| `engine/route_set_64B` | 3.11 µs | **2.83 µs** | **-7.6%** |

## Running benchmarks

### Running locally

Run the full head-to-head suite locally with rootless Podman or Docker (`--network=host` avoids container NAT overhead):

```bash
# build server and CLI with all features
cargo build --release -p ember-server --features jemalloc,vector,grpc,protobuf,encryption
cargo build --release -p emberkv-cli

# built-in benchmark against Ember, Redis, or Dragonfly
./target/release/ember-cli -p 6379 benchmark -n 2000000 -c 50 -P 16 -d 64

# run Redis or Dragonfly locally for head-to-head comparison
podman run --rm --network=host redis:7-alpine redis-server --port 6399 --save "" --appendonly no
podman run --rm --network=host --security-opt seccomp=unconfined --ulimit memlock=-1 \
  docker.dragonflydb.io/dragonflydb/dragonfly:latest --port 6389 --dbfilename ""

# steady-state memtier_benchmark (5s per test)
podman run --rm --network=host redislabs/memtier_benchmark:latest \
  -s 127.0.0.1 -p 6379 --threads=4 --clients=12 --test-time=5 \
  --pipeline=16 --data-size=64 --ratio=1:10 --key-minimum=1 --key-maximum=1000000 --hide-histogram
```

Or run the shell scripts directly when `redis-server`, `redis-benchmark`, `memtier_benchmark`, `dragonfly`, and Docker are installed:

```bash
./bench/bench-quick.sh           # quick sanity check (~10s)
./bench/compare-redis.sh         # redis-benchmark comparison
./bench/bench-memtier.sh         # memtier_benchmark comparison
./bench/bench-memory.sh --vector # memory comparison
./bench/bench-encryption.sh      # plaintext vs AES-256-GCM AOF
./bench/bench-vector.sh --qdrant --ember-grpc  # vector comparison
./bench/bench-grpc.sh            # gRPC vs RESP3
./bench/bench-pubsub.sh          # pub/sub fan-out
./bench/bench-proto.sh           # protobuf storage overhead
./bench/bench-all.sh             # run all scripts sequentially
```

### Microbenchmarks

```bash
cargo bench -p emberkv-core   # keyspace, sorted set, hash, expiry, engine
cargo bench -p ember-protocol # RESP3 parse, pipeline, command dispatch, serialize
```

### Regression checks

`bench/check-regression.py` (stdlib-only Python 3) captures Criterion microbenchmark estimates and local `ember-cli benchmark` throughput (P=1 and P=16 SET/GET, median of 3 rounds) as JSON and flags regressions past a configurable threshold:

```bash
# save a baseline before making changes
python3 bench/check-regression.py --save-baseline /tmp/ember-base.json

# after making changes, run and compare in one command
python3 bench/check-regression.py --run-and-compare /tmp/ember-base.json \
  --max-regression-pct 15 --markdown-out /tmp/ember-diff.md

# or compare two saved reports directly
python3 bench/check-regression.py --compare /tmp/ember-base.json /tmp/ember-head.json \
  --max-regression-pct 15
```

Pass `--suite criterion` or `--suite throughput` to run only one half of the suite, or `--criterion-filter <regex>` to narrow the microbenchmarks.

In GitHub Actions, [.github/workflows/bench.yml](../.github/workflows/bench.yml) compares base (`main`) against head on the same runner to avoid cross-runner CPU variance, writes the diff table to the job summary, and uploads the JSON reports as artifacts. Trigger it by:

- Adding the `benchmark` label to a pull request (normal PRs skip it).
- Opening the Actions tab, selecting the `bench` workflow, and starting a manual run (with optional `max_regression_pct` and `base_ref` inputs).
- Waiting for the weekly Monday 04:00 UTC scheduled run.

## Scripts

| Script | Description |
|--------|-------------|
| `check-regression.py` | Save and compare Criterion and throughput baselines; exit non-zero on regression |
| `test_check_regression.py` | Unit tests for `check-regression.py` |
| `bench-all.sh` | Run all benchmarks sequentially (builds with all features) |
| `bench.sh` | Full benchmark comparing Ember and Redis |
| `bench-quick.sh` | Quick sanity check (~10 seconds) |
| `bench-memory.sh` | Memory usage across strings, hashes, sorted sets, and vectors |
| `compare-redis.sh` | Multi-workload comparison using `redis-benchmark` |
| `bench-memtier.sh` | Throughput and latency comparison using `memtier_benchmark` |
| `bench-encryption.sh` | Encryption at rest overhead (plaintext vs AES-256-GCM) |
| `bench-vector.sh` | Vector similarity: Ember vs ChromaDB vs pgvector vs Qdrant |
| `bench-grpc.sh` | gRPC vs RESP3 standard operations |
| `bench-pubsub.sh` | Pub/sub throughput and fan-out latency |
| `bench-proto.sh` | Protobuf storage overhead (`PROTO.*` vs raw `SET`/`GET`) |
| `bench-datatypes.sh` | Data type throughput for lists, sets, sorted sets, and hashes |
| `bench-stress.sh` | Stress tests for large values, eviction, and connection storms |
| `setup-vm.sh` | Bootstrap dependencies on a fresh Ubuntu VM |
| `setup-vm-vector.sh` | Install additional dependencies for vector benchmarks |
