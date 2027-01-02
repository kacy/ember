# Benchmarks

Performance benchmarks comparing Ember (Pith `v0.5.0`) against Redis, Dragonfly, ChromaDB, pgvector, and Qdrant.

## Test environment

All head-to-head results below were measured sequentially on the same quiet machine with one server running at a time and no background contention:

| Component | Configuration |
|-----------|---------------|
| Hardware | AMD Ryzen 9 9950X (16 cores / 32 threads), Linux 7.3.8 |
| Ember | `v0.5.0` (Pith `0.2.21`, LLVM `--release`, `PITH_CPU=native`, 16 shards unless noted, **0 `unsafe`**, `8.4 MB` binary with all features built in) |
| Redis | `v7.4.12` (`docker.io/library/redis:7-alpine`, `--save "" --appendonly no`) |
| Dragonfly | `v2.2.1` (`docker.dragonflydb.io/dragonflydb/dragonfly:latest`, native `io_uring`, `--dbfilename ""`) |
| Vector databases | ChromaDB (`chromadb/chroma:latest`), pgvector (PostgreSQL 18, `shared_buffers=256MB`, `maintenance_work_mem=256MB`), Qdrant `v1.20.4` |
| Clients | `memtier_benchmark` `v2.6.2` (5s steady-state per test), `ember-cli benchmark`, Python 3 (`redis-py`, `ember-py`, `chromadb`, `psycopg2`, `qdrant-client`) |
| Networking | Competitor containers run under rootless Podman with `--network=host` (direct host loopback, no bridge NAT overhead) |

## Throughput and latency (Ember vs Redis vs Dragonfly)

### `memtier_benchmark` (4 threads x 12 clients = 48 connections, 5s steady-state)

Ember outperforms both Redis 7.4.12 and Dragonfly 2.2.1 (`io_uring`) across all 8 workloads on **both throughput and p99 latency**:

| Workload | Ember (ops/s) | Ember p99 | Redis (ops/s) | Redis p99 | Dragonfly (ops/s) | Dragonfly p99 |
|----------|--------------:|----------:|--------------:|----------:|------------------:|--------------:|
| SET (64B, P=16) | **7,139,911** | **0.18ms** | 2,456,788 | 0.46ms | 3,480,023 | 0.55ms |
| GET (64B, P=16) | **7,891,846** | **0.17ms** | 2,858,705 | 0.42ms | 3,819,724 | 0.50ms |
| Mixed 1:10 (64B, P=16) | **8,032,958** | **0.17ms** | 2,754,214 | 0.44ms | 3,800,084 | 0.50ms |
| Mixed 1:1 (64B, P=16) | **7,531,306** | **0.18ms** | 2,634,056 | 0.45ms | 3,589,182 | 0.53ms |
| SET (1KB, P=16) | **4,431,418** | **0.30ms** | 1,842,283 | 0.58ms | 2,342,025 | 0.87ms |
| GET (1KB, P=16) | **4,966,832** | **0.27ms** | 1,997,175 | 0.67ms | 2,655,268 | 0.78ms |
| SET (64B, P=1) | **999,114** | **0.09ms** | 471,524 | 0.20ms | 607,609 | 0.73ms |
| GET (64B, P=1) | **1,051,442** | **0.09ms** | 489,060 | 0.19ms | 612,326 | 0.73ms |

### `ember-cli benchmark` (50 clients, 2M req P>=16, 1M req P=4 and 1KB, 500k req P=1)

| Test | Ember (16 shards) | Redis 7.4.12 | Dragonfly 2.2.1 |
|------|------------------:|-------------:|----------------:|
| SET (3B, P=16) | **8,512,747** | 2,336,588 | 4,443,695 |
| GET (3B, P=16) | **8,955,908** | 2,702,133 | 4,685,820 |
| SET (64B, P=16) | **7,744,791** | 2,088,162 | 4,134,582 |
| GET (64B, P=16) | **8,301,073** | 2,271,180 | 4,603,920 |
| SET (1KB, P=16) | **5,428,940** | 1,110,185 | 2,879,630 |
| GET (1KB, P=16) | **5,888,809** | 1,246,378 | 3,688,501 |
| SET (64B, P=1) | **932,289** | 446,047 | 692,753 |
| GET (64B, P=1) | **902,811** | 480,530 | 708,823 |

Redis 7's `redis-benchmark` uses a 250ms timer loop that clips throughput above roughly 1 to 2M ops/sec on fast multi-core CPUs, so these runs use steady-state `memtier_benchmark` and `ember-cli benchmark`.

### Summary vs Redis and Dragonfly (64B, P=16)

| Benchmark | SET vs Redis | GET vs Redis | SET vs Dragonfly | GET vs Dragonfly |
|-----------|-------------:|-------------:|-----------------:|-----------------:|
| `memtier_benchmark` (48c, 5s) | **2.91x** | **2.76x** | **2.05x** | **2.07x** |
| `ember-cli benchmark` (50c, 16 shards) | **3.71x** | **3.65x** | **1.87x** | **1.80x** |
| `ember-cli benchmark` (50c, 64 shards) | **3.81x** | **3.79x** | **1.93x** | **1.87x** |

Ember is narrower than Redis and Dragonfly, which have years of production history and broader command sets. Two clear gaps remain:

- Full Redis API compatibility (200+ commands vs Ember's 189 top-level commands), plus Lua scripting, Streams, Geo, and modules.
- Dragonfly's Dashtable still uses less memory per item (`48` to `64 B` vs Ember's `79` to `144 B`; see [Memory usage](#memory-usage)). Ember now matches or beats Redis 7.4.12 on string, set, and sorted-set RAM.

## Pipeline and shard scaling

### Pipeline depth sweep (`ember-cli benchmark`, 64B, 50 clients)

| Pipeline | Ember (16sh) SET | Ember (16sh) GET | Redis SET | Redis GET | Dragonfly SET | Dragonfly GET |
|----------|-----------------:|-----------------:|----------:|----------:|--------------:|--------------:|
| P=1 | **932,289** | **902,811** | 446,047 | 480,530 | 692,753 | 708,823 |
| P=4 | **3,153,975** | **2,408,266** | 1,241,722 | 1,381,876 | 1,949,540 | 2,102,725 |
| P=16 | **7,744,791** | **8,301,073** | 2,088,162 | 2,271,180 | 4,134,582 | 4,603,920 |
| P=64 | **11,538,799** | **12,337,937** | 2,790,336 | 2,821,024 | 7,832,508 | 8,791,492 |
| P=256 (16sh) | **13,278,591** | 14,159,369 | 2,679,660 | 3,363,305 | 11,872,376 | **14,368,469** |
| P=256 (64sh) | **17,445,611** | **20,410,762** | 2,679,660 | 3,363,305 | 11,872,376 | 14,368,469 |

Ember leads at `P=1` through `P=64` on 16 shards, ties Dragonfly on `P=256` GET (`14.16M` vs `14.37M`) while leading `P=256` SET (`13.28M` vs `11.87M`), and reaches **17.45M SET / 20.41M GET** (`5µs`/`4µs` p99) at 64 shards.

### Shard scaling (`ember-cli benchmark`, 64B, P=16, 2M req, 50 clients)

| Shards | SET (ops/s) | GET (ops/s) | SET p99 | GET p99 | vs 1 shard |
|-------:|------------:|------------:|--------:|--------:|-----------:|
| 1 | 1,548,024 | 1,585,251 | 63µs | 63µs | 1.0x |
| 4 | 5,129,935 | 5,582,765 | 22µs | 20µs | 3.3x to 3.5x |
| 8 | 6,947,495 | 8,410,484 | 18µs | 12µs | 4.5x to 5.3x |
| 16 | 7,528,402 | 8,165,266 | 16µs | 12µs | 4.9x to 5.2x |
| 32 | 7,847,917 | 8,193,461 | 14µs | 11µs | 5.1x to 5.2x |
| 64 | **7,960,679** | **8,605,951** | **12µs** | **9µs** | **5.1x to 5.4x** |

With M:N green tasks and fine-grained per-shard mutexes (no cross-thread channel hops per request), throughput scales monotonically all the way to 64 shards without degrading past 8 shards.

## Data type throughput and transactions

### Data types (`ember-cli benchmark`, 64B, P=16, 1M req, 50 clients)

Each data-type workload uses its own key prefix (`key:`, `list:`, `set:`, `zset:`, `hash:`). Ember column reflects direct-append `ValueSlab` and packed `ZBlock` sorted sets:

| Command | Ember (16sh) | Redis 7.4.12 | Dragonfly 2.2.1 | Ember vs Redis |
|---------|-------------:|-------------:|----------------:|---------------:|
| SET | **6,984,435** | 2,088,162 | 4,134,582 | 3.3x |
| GET | **14,392,692** | 2,271,180 | 4,603,920 | 6.3x |
| LPUSH | **5,114,240** | 1,278,103 | 4,454,730 | 4.0x |
| SADD | **9,972,172** | 1,711,333 | 4,434,171 | 5.8x |
| ZADD | **9,448,756** | 619,360 | 4,165,001 | 15.3x |
| HSET | **6,790,535** | 1,728,539 | 4,647,541 | 3.9x |
| HGET | **11,745,902** | 1,964,576 | 4,400,730 | 6.0x |

With `ValueSlab` packing all 100k keys into contiguous `<= 960 B` pages inside L3 cache and `ZBlock` eliminating per-member heap chasing, 2M-request `GET` reaches `15.32M` ops/s (`2.3µs` p50), `P=1` reaches `1.28M` SET/s and `1.69M` GET/s, and `ZADD` reaches `9.45M` ops/s (`2.27x` Dragonfly).

### Transaction overhead (`ember-cli benchmark -t set,multi`, 200k req, 50 clients, P=1, 64B)

| Test | Ember (16sh) | Redis 7.4.12 | Dragonfly 2.2.1 |
|------|-------------:|-------------:|----------------:|
| Bare SET (P=1) | **856,391** | 471,425 | 677,037 |
| MULTI/SET/EXEC (P=1) | **633,584** | 404,169 | 626,453 |
| Overhead | 26.0% | 14.3% | **7.5%** |

Ember leads on raw `MULTI/SET/EXEC` throughput (`1.57x` Redis and slightly ahead of Dragonfly), though its per-transaction overhead percentage is higher than Dragonfly's.

## Persistence and encryption at rest

AOF with `appendfsync everysec` on local NVMe (`ember-cli benchmark`, 64B, 50 clients, 1M req at P=16, 300k req at P=1):

| Mode | SET P=16 | GET P=16 | SET vs no persistence | SET P=1 | GET P=1 |
|------|---------:|---------:|----------------------:|--------:|--------:|
| Ember (no persistence) | **7,462,604** | 7,999,397 | 100% | 887,484 | 1,041,785 |
| Ember (plaintext AOF `everysec`) | **6,108,396** | **8,668,775** | 81.9% (-18.1%) | **917,100** | 993,436 |
| Ember (AES-256-GCM AOF `everysec`) | **5,277,596** | 6,993,051 | 70.7% (-13.6% vs plain AOF) | 888,378 | **1,068,207** |
| Redis (no persistence) | 2,088,162 | 2,271,180 | 100% | 446,047 | 480,530 |
| Redis (plaintext AOF `everysec`) | 1,076,272 | 2,303,713 | 51.5% (-48.5%) | - | - |

Even with full AES-256-GCM encryption at rest (`SecretBytes` + per-file HKDF + stateful AES-GCM + hardware CLMUL CRC32), Ember writes **4.90x faster than Redis with plaintext AOF** at P=16 and shows no measurable overhead at P=1.

## Memory usage

Per-item memory footprint measured across 100,000 items of each type (reporting `INFO memory` delta / OS RSS delta per item):

| Data type | Ember (16sh) | Ember `v0.5.0` | Redis 7.4.12 | Dragonfly 2.2.1 |
|-----------|-------------:|---------------:|-------------:|----------------:|
| String (64B) | 140 B *(144 B RSS Δ)* | 250 B *(271 B RSS Δ)* | 147 B *(144 B RSS Δ)* | **48 B** *(60 B RSS Δ)* |
| String (64B, `allkeys-lru`) | 140 B *(145 B RSS Δ)* | *(384 B RSS Δ)* | - | - |
| Hash (5 fields) | 132 B *(144 B RSS Δ)* | 246 B *(274 B RSS Δ)* | 131 B *(129 B RSS Δ)* | **64 B** *(80 B RSS Δ)* |
| Set (5 members) | 86 B *(87 B RSS Δ)* | *(274 B RSS Δ)* | - | - |
| Sorted set (100k members) | 80 B *(79 B RSS Δ)* | 152 B *(167 B RSS Δ)* | 97 B *(81 B RSS Δ)* | **54 B** *(59 B RSS Δ)* |
| Vector (128d, M=16, `F32` / `F16` / `Q8`) | 1,276 / 1,022 / **884 B** *(RSS Δ)* | ~1,830 B *(RSS Δ)* | - | - |

Direct-append `ValueSlab` (`src/slab.pith`), 1-byte compact listpack lengths, packed `ZBlock` sorted sets, and Swiss-table `random_key()` LRU cut per-key RAM by 47% to 68% across all types without adding any `unsafe` code. Ember matches or beats Redis 7.4.12 on strings (`140 B` vs `147 B`) and sorted sets (`79 B` vs `81 B` RSS), while Dragonfly's Dashtable keeps the lowest overall per-item footprint.

## Vector similarity

Ember (pure-Pith SIMD HNSW, 0 `unsafe`, zero C++ dependencies) vs ChromaDB vs pgvector (PostgreSQL 18) vs Qdrant `v1.20.4`. All systems were tested with 100k random 128-dim unit vectors, cosine metric, k=10 kNN search, and HNSW parameters `M=16`, `ef_construction=64`. Loaded memory was measured with all 100k vectors and the HNSW index in RAM before teardown.

| Metric | Ember `Q8` (1 key, RESP) | Ember `F32` (1 key, RESP) | Ember `Q8` (16 parts, `VSIM_MULTI`) | Ember `F32` (16 parts, `VSIM_MULTI`) | ChromaDB | pgvector (pg18) | Qdrant v1.20.4 |
|--------|-------------------------:|--------------------------:|------------------------------------:|-------------------------------------:|---------:|----------------:|---------------:|
| Insert (vectors/sec) | 2,810 | 2,470 | 34,394 | **45,244** | 10,950 | 388 *(376 w/ idx)* | 41,906 |
| Query (queries/sec) | **2,895** | 2,084 | 1,174 | 910 | 1,291 | 2,000 | 671 |
| Query p99 (ms) | **0.45** | 0.59 | 1.07 | 1.40 | 1.12 | 0.68 | 1.95 |
| Loaded memory (MiB / MB) | **84.3 MiB** | 121.6 MiB | - | - | 159 MB | 193 MB | 1,107 MB |

### Quantization and parallel `VSIM_MULTI` breakdown (100k x 128d, M=16, ef=64)

| Mode | Loaded RSS | RSS / vector | INFO / vector | Insert (vec/s) | Query (qps) | Query p99 | vs sequential `VSIM` |
|------|-----------:|-------------:|--------------:|---------------:|------------:|----------:|---------------------:|
| `F32` (single key) | 121.64 MiB | 1,275.5 B | 850.7 B | 2,470 | 2,084 | 0.59ms | - |
| `F16` (single key) | 97.42 MiB | 1,021.5 B | 594.7 B | 2,042 | 1,334 | 1.18ms | - |
| `Q8` (single key) | **84.32 MiB** | **884.2 B** | **466.7 B** | 2,810 | **2,895** | **0.45ms** | - |
| `Q8` (16 partitions, `VSIM_MULTI`) | - | - | - | 34,394 | **1,174** | **1.07ms** | **6.0x** (`196` seq) |
| `F32` (16 partitions, `VSIM_MULTI`) | - | - | - | **45,244** | 910 | 1.40ms | **5.7x** (`159` seq) |

Packed 64-vector pages, in-place bounded layer-0 neighbor arrays, and lazy upper-layer allocations cut `F32` memory from `183 MB` (`v0.5.0`) to `121.6 MiB` and raised single-key `F32` query speed to `2,084` qps (`0.59ms` p99), edging past pgvector (`2,000` qps, `0.68ms` p99).

Real `Q8` scalar quantization cuts memory further to `84.3 MiB` (`13x` less RAM than Qdrant) and reaches `2,895` qps (`0.45ms` p99). On clustered 5k x 128d embeddings, `recall@10` holds within 0.8 points of `F32` (`85.0%` `F32`, `84.2%` `Q8`, `83.5%` `F16`), and hybrid `VSIM ... FILTER` at 5% selectivity runs at `8,942` qps with 100% predicate accuracy.

Across 16 sharded keys, parallel bulk insert reaches `45,244` vec/s (`F32`, ahead of Qdrant's `41,906` vec/s), and server-side green-task scatter-gather (`VSIM_MULTI`) lifts sharded queries from `119` qps (`v0.5.0`) to `1,174` qps (`Q8`, `1.07ms` p99).

## gRPC vs RESP3, pub/sub, protobuf, and stress

### gRPC vs RESP3 (`bench/bench-grpc.py`, 100k req, 64B, Python clients)

| Test | ops/sec | p50 (ms) | p99 (ms) |
|------|--------:|---------:|---------:|
| RESP3 SET (sequential) | 71,097 | 0.014 | 0.016 |
| RESP3 GET (sequential) | 70,233 | 0.014 | 0.015 |
| RESP3 SET (pipelined, batch=100) | 233,686 | 0.004 | 0.006 |
| RESP3 GET (pipelined, batch=100) | **346,027** | **0.003** | **0.003** |
| gRPC SET (unary) | 26,878 | 0.035 | 0.059 |
| gRPC GET (unary) | 22,033 | 0.046 | 0.066 |

### Pub/sub fan-out (`bench/bench-pubsub.py`, 10k msgs)

| Test | Pub msg/s | Fan-out msg/s | p99 (ms) |
|------|----------:|--------------:|---------:|
| 1 sub, 64B, SUBSCRIBE | 46,173 | 46,173 | 0.067 |
| 10 sub, 64B, SUBSCRIBE | 10,068 | 100,679 | 0.623 |
| 100 sub, 64B, SUBSCRIBE | 1,066 | **106,556** | 6.858 |
| 1 sub, 1KB, SUBSCRIBE | **50,433** | 50,433 | **0.059** |
| 10 sub, 1KB, SUBSCRIBE | 9,777 | 97,771 | 0.634 |
| 100 sub, 1KB, SUBSCRIBE | 986 | 98,552 | 7.289 |
| 10 sub, 64B, PSUBSCRIBE | 9,755 | 97,549 | 0.619 |
| 100 sub, 64B, PSUBSCRIBE | 1,005 | 100,533 | 7.213 |

### Protobuf storage overhead (`bench/bench-proto.py`, 100k req, 28B `bench.User`)

| Test | ops/sec | p50 (ms) | p99 (ms) |
|------|--------:|---------:|---------:|
| Raw SET | 69,051 | 0.014 | 0.016 |
| PROTO.SET | 64,729 | 0.015 | 0.017 |
| Raw GET | 69,968 | 0.014 | 0.016 |
| PROTO.GET | 66,157 | 0.015 | 0.017 |
| PROTO.GETFIELD | 65,771 | 0.015 | 0.016 |
| PROTO.SETFIELD | 64,137 | 0.015 | 0.017 |

Server-side schema validation and field access add about 5% to 6% overhead over raw `SET` and `GET` (1 µs p50 delta).

### Large values, eviction, and connection storm (`ember-cli benchmark`, P=16, 50 clients)

| Test | SET (ops/sec) | GET (ops/sec) |
|------|--------------:|--------------:|
| 64B (P=16) | 7,444,230 | 8,566,657 |
| 256B (P=16) | 7,467,257 | 7,832,344 |
| 1KB (P=16) | 4,222,378 | 5,998,750 |
| 4KB (P=16) | 1,619,714 | 2,803,788 |
| 16KB (P=16) | 384,812 | 777,601 |
| 64KB (P=16) | 77,774 | 115,081 |
| 32MB `allkeys-lru` eviction (256B, P=16) | 3,705,135 | 7,571,485 |
| 32MB `allkeys-lru` eviction (256B, P=1) | 895,421 | - |
| 100 / 500 / 1,000 clients SET (64B, P=16) | **7.91M / 8.30M / 7.63M** | - |

## Hot-path microbenchmarks

Measured with `make bench-micro` (`src/bench_micro.pith`, LLVM `--release`, `PITH_CPU=native`):

| Benchmark | Latency |
|-----------|--------:|
| `parse_request/ping` | 64.49 ns/op |
| `parse_request/get` | 92.20 ns/op |
| `parse_request/set_64B` | 120.18 ns/op |
| `resp3_serialize/simple_ok` | **1.13 ns/op** |
| `resp3_serialize/bulk_64B` | **4.71 ns/op** |
| `keyspace_get/64B` | 19.00 ns/op |
| `keyspace_get_into_resp/64B` | **15.45 ns/op** |
| `keyspace_set_overwrite/64B` | 28.62 ns/op |

## Running benchmarks

### Running locally

Run the full head-to-head suite locally with rootless Podman or Docker (`--network=host` avoids container NAT overhead):

```bash
# build server and CLI (all features built in)
make release

# built-in benchmark against Ember, Redis, or Dragonfly
./bin/ember-cli -p 6379 benchmark -n 2000000 -c 50 -P 16 -d 64

# run Redis or Dragonfly locally for head-to-head comparison
podman run --rm --network=host redis:7-alpine redis-server --port 6399 --save "" --appendonly no
podman run --rm --network=host --security-opt seccomp=unconfined --ulimit memlock=-1 \
  docker.dragonflydb.io/dragonflydb/dragonfly:latest --port 6389 --dbfilename ""

# steady-state memtier_benchmark (5s per test)
podman run --rm --network=host redislabs/memtier_benchmark:latest \
  -s 127.0.0.1 -p 6379 --threads=4 --clients=12 --test-time=5 \
  --pipeline=16 --data-size=64 --ratio=1:10 --key-minimum=1 --key-maximum=1000000 --hide-histogram
```

Or run the shell scripts directly when `redis-server`, `redis-benchmark`, `memtier_benchmark`, `dragonfly`, and Docker/Podman are installed:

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
make bench-micro                 # RESP3 parse/serialize + keyspace hot-path microbenchmarks
```

### Regression checks

`bench/check-regression.py` (stdlib-only Python 3) captures local `ember-cli benchmark` throughput and p99 latency (P=1 and P=16 SET/GET, median of 3 rounds) as JSON and flags regressions past a configurable threshold:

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

In GitHub Actions, [.github/workflows/bench.yml](../.github/workflows/bench.yml) compares base (`main`) against head on the same runner so cross-runner CPU noise does not skew the diff. It writes the diff table to the job summary and uploads the JSON reports as artifacts. You can trigger it three ways:

- Adding the `benchmark` label to a pull request (normal PRs skip it).
- Opening the Actions tab, selecting the `bench` workflow, and starting a manual run (with optional `max_regression_pct` and `base_ref` inputs).
- Waiting for the weekly Monday 04:00 UTC scheduled run.

## Scripts

| Script | Description |
|--------|-------------|
| `check-regression.py` | Save and compare throughput/latency baselines; exit non-zero on regression |
| `test_check_regression.py` | Unit tests for `check-regression.py` |
| `bench-all.sh` | Run all benchmarks sequentially |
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
