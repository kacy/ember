# Benchmarks

Performance benchmarks comparing Ember (Pith, direct-append `ValueSlab`, real `F16`/`Q8` vectors, 0 `unsafe`) against Redis 7.4.12, Dragonfly 2.2.1 (`io_uring`), ChromaDB, pgvector (PostgreSQL 18), and Qdrant 1.20.4.

## Test environment

All head-to-head results below were measured sequentially on the same quiet machine with one server running at a time and no background contention:

| Component | Configuration |
|-----------|---------------|
| Hardware | AMD Ryzen 9 9950X (16 cores / 32 threads), Linux 7.3.8 |
| Ember | Pith `0.2.21`, LLVM `--release`, `PITH_CPU=native`, 16 shards unless noted, 0 `unsafe`, `9.1 MB` binary with all features built in |
| Redis | `v7.4.12` (`docker.io/library/redis:7-alpine`, `--save "" --appendonly no`) |
| Dragonfly | `v2.2.1` (`docker.dragonflydb.io/dragonflydb/dragonfly:latest`, native `io_uring`, `--dbfilename ""`) |
| Vector databases | ChromaDB (`chromadb/chroma:latest`), pgvector (PostgreSQL 18, `shared_buffers=256MB`, `maintenance_work_mem=256MB`), Qdrant `v1.20.4` |
| Clients | `memtier_benchmark` `v2.6.2` (5s steady-state per test), Pith `ember-cli benchmark`, Python 3 (`redis-py`, `ember-py`, `chromadb`, `psycopg2`, `qdrant-client`) |
| Networking | Competitor containers run under rootless Podman with `--network=host` (direct host loopback, no bridge NAT overhead) |

## Throughput and latency (Ember vs Redis vs Dragonfly)

### `memtier_benchmark` (4 threads x 12 clients = 48 connections, 5s steady-state)

Ember outperforms both Redis 7.4.12 and Dragonfly 2.2.1 (`io_uring`) across all 8 workloads on throughput and ties or beats both on p99 latency:

| Workload | Ember (ops/s) | Ember p99 | Redis (ops/s) | Redis p99 | Dragonfly (ops/s) | Dragonfly p99 |
|----------|--------------:|----------:|--------------:|----------:|------------------:|--------------:|
| SET (64B, P=16) | **6,092,859** | **0.26ms** | 2,545,584 | 0.44ms | 3,479,638 | 0.56ms |
| GET (64B, P=16) | **7,140,523** | **0.20ms** | 2,721,534 | 0.45ms | 3,329,897 | 1.06ms |
| Mixed 1:10 (64B, P=16) | **7,123,673** | **0.20ms** | 2,783,456 | 0.43ms | 3,075,151 | 1.42ms |
| Mixed 1:1 (64B, P=16) | **6,695,362** | **0.22ms** | 2,628,046 | 0.44ms | 3,616,499 | 0.53ms |
| SET (1KB, P=16) | **3,693,420** | **0.58ms** | 1,865,484 | **0.58ms** | 2,365,986 | 0.86ms |
| GET (1KB, P=16) | **5,445,220** | **0.26ms** | 2,004,171 | 0.67ms | 2,600,643 | 0.82ms |
| SET (64B, P=1) | **927,372** | **0.10ms** | 477,725 | 0.20ms | 605,240 | 0.72ms |
| GET (64B, P=1) | **921,063** | **0.10ms** | 491,463 | 0.19ms | 603,919 | 0.74ms |

### `ember-cli benchmark` (50 clients, 2M req P>=16, 1M req P=4 and 1KB, 500k req P=1)

| Test | Ember (16 shards) | Redis 7.4.12 | Dragonfly 2.2.1 |
|------|------------------:|-------------:|----------------:|
| SET (3B, P=16) | **6,691,422** | 2,273,574 | 5,586,077 |
| GET (3B, P=16) | **14,095,303** | 2,565,403 | 5,914,817 |
| SET (64B, P=16) | **6,701,667** | 2,077,444 | 5,404,257 |
| GET (64B, P=16) | **12,888,738** | 2,302,621 | 5,900,532 |
| SET (1KB, P=16) | 3,206,837 | 1,120,065 | **4,288,171** |
| GET (1KB, P=16) | **7,990,940** | 1,245,266 | 4,778,107 |
| SET (64B, P=1) | **1,124,010** | 392,680 | 785,661 |
| GET (64B, P=1) | **1,495,035** | 407,209 | 741,719 |

Redis 7's `redis-benchmark` uses a 250ms timer loop that clips throughput above roughly 1 to 2M ops/sec on fast multi-core CPUs, so these runs use steady-state `memtier_benchmark` and `ember-cli benchmark`.

### Summary vs Redis and Dragonfly (64B, P=16)

| Benchmark | SET vs Redis | GET vs Redis | SET vs Dragonfly | GET vs Dragonfly |
|-----------|-------------:|-------------:|-----------------:|-----------------:|
| `memtier_benchmark` (48c, 5s) | **2.39x** | **2.62x** | **1.75x** | **2.14x** |
| `ember-cli benchmark` (50c, 16 shards) | **3.23x** | **5.60x** | **1.24x** | **2.18x** |
| `ember-cli benchmark` (50c, 64 shards) | **4.01x** | **7.05x** | **1.54x** | **2.75x** |

Ember is narrower than Redis and Dragonfly, which have years of production history and broader command sets. Clear trade-offs remain in three areas:

- Full Redis API compatibility (200+ commands vs Ember's 189 top-level commands), plus Lua scripting, Streams, Geo, and modules.
- Dragonfly's Dashtable uses less memory per item for strings (`48 B` vs `134 B`), hashes (`64 B` vs `110 B`), and sorted sets (`54 B` vs `76 B`), though Ember beats Redis across all four measured data types and beats Dragonfly by 3.1x on 5-member sets (`86 B` vs `265 B` RSS; see [Memory usage](#memory-usage)).
- On `ember-cli benchmark`, Dragonfly leads `1KB` SET (`4.29M` vs `3.21M`) and deep-pipeline 16-shard `P=64`/`P=256` SET (`8.57M`/`10.07M` vs `8.18M`/`8.50M`), while Ember leads `GET` across every size and pipeline depth (`19.15M` at 16sh `P=256`, `32.42M` at 64sh `P=256`) and leads `memtier_benchmark` across all 8 workloads.

## Pipeline and shard scaling

### Pipeline depth sweep (`ember-cli benchmark`, 64B, 50 clients)

| Pipeline | Ember (16sh) SET | Ember (16sh) GET | Redis SET | Redis GET | Dragonfly SET | Dragonfly GET |
|----------|-----------------:|-----------------:|----------:|----------:|--------------:|--------------:|
| P=1 | **1,124,010** | **1,495,035** | 392,680 | 407,209 | 785,661 | 741,719 |
| P=4 | **3,753,521** | **4,011,575** | 1,095,498 | 1,181,117 | 2,328,251 | 2,307,759 |
| P=16 | **6,701,667** | **12,888,738** | 2,077,444 | 2,302,621 | 5,404,257 | 5,900,532 |
| P=64 | 8,183,410 | **17,255,604** | 2,577,424 | 2,998,477 | **8,569,428** | 6,596,043 |
| P=256 (16sh) | 8,495,973 | **19,149,643** | 2,584,957 | 3,245,246 | **10,072,728** | 17,597,775 |
| P=256 (64sh) | **11,242,625** | **32,421,369** | 2,584,957 | 3,245,246 | 10,072,728 | 17,597,775 |

Ember leads `GET` at every pipeline depth (`19.15M` at 16 shards `P=256`, `32.42M` with `1.0µs` p50 / `5.0µs` p99 at 64 shards `P=256`) and leads `SET` at `P=1` through `P=16` on 16 shards and at `P=256` on 64 shards (`11.24M`).

### Shard scaling (`ember-cli benchmark`, 64B, P=16, 2M req, 50 clients)

| Shards | SET (ops/s) | GET (ops/s) | SET p50 / p99 | GET p50 / p99 | vs 1 shard |
|-------:|------------:|------------:|--------------:|--------------:|-----------:|
| 1 | 1,165,149 | 1,886,571 | 41.4µs / 82.9µs | 25.0µs / 60.0µs | 1.0x |
| 4 | 3,249,879 | 6,270,942 | 14.3µs / 34.0µs | 6.8µs / 21.2µs | 2.8x to 3.3x |
| 8 | 5,247,299 | 10,972,428 | 7.7µs / 26.6µs | 3.2µs / 19.6µs | 4.5x to 5.8x |
| 16 | 6,717,744 | 13,995,281 | 5.1µs / 26.3µs | 2.4µs / 16.4µs | 5.8x to 7.4x |
| 32 | 7,748,182 | 15,433,789 | 4.1µs / 25.2µs | 2.2µs / 15.3µs | 6.6x to 8.2x |
| 64 | **8,334,002** | **16,221,892** | **3.6µs / 26.0µs** | **2.1µs / 16.2µs** | **7.2x to 8.6x** |

With M:N green tasks, tcache-sized `ValueSlab` pages (`<= 960 B`), and fine-grained per-shard mutexes, throughput scales monotonically all the way to 64 shards (`7.2x` SET, `8.6x` GET).

## Data type throughput and transactions

### Data types (`ember-cli benchmark`, 64B, P=16, 1M req, 50 clients)

Each data-type workload uses its own key prefix (`key:`, `list:`, `set:`, `zset:`, `hash:`):

| Command | Ember (16sh) | Redis 7.4.12 | Dragonfly 2.2.1 | Ember vs Redis | Ember vs Dragonfly |
|---------|-------------:|-------------:|----------------:|---------------:|-------------------:|
| SET | **7,561,864** | 2,081,005 | 5,399,717 | 3.6x | 1.4x |
| GET | **12,093,144** | 2,302,256 | 5,965,463 | 5.3x | 2.0x |
| LPUSH | **5,088,200** | 1,155,447 | 4,952,558 | 4.4x | 1.0x |
| SADD | **9,757,084** | 2,096,096 | 5,333,898 | 4.7x | 1.8x |
| ZADD | **8,866,943** | 1,813,557 | 5,456,323 | 4.9x | 1.6x |
| HSET | **6,753,398** | 1,693,362 | 4,969,300 | 4.0x | 1.4x |
| HGET | **10,139,157** | 2,251,119 | 5,396,486 | 4.5x | 1.9x |

Ember leads both Redis 7.4.12 and Dragonfly 2.2.1 across all 7 data-type workloads. Packing 100k keys into contiguous `ValueSlab` pages inside L3 cache lifted `GET` and `HGET`, and packed `ZBlock` sorted sets lifted `ZADD` to `8.87M` ops/s (`1.63x` Dragonfly).

### Transaction overhead (`ember-cli benchmark -t set,multi`, 200k req, 50 clients, P=1, 64B)

| Test | Ember (16sh) | Redis 7.4.12 | Dragonfly 2.2.1 |
|------|-------------:|-------------:|----------------:|
| Bare SET (P=1) | **1,177,957** | 392,246 | 771,455 |
| MULTI/SET/EXEC (P=1) | **713,707** | 342,366 | 623,004 |
| Overhead | 39.4% | **12.7%** | 19.2% |

Ember leads on raw `MULTI/SET/EXEC` throughput (`2.08x` Redis, `1.15x` Dragonfly), though its percentage drop from bare `SET` is larger because bare `SET` runs faster (`1.18M` vs `771k` / `392k`).

## Persistence and encryption at rest

AOF with `appendfsync everysec` on local NVMe (`ember-cli benchmark`, 64B, 50 clients, 1M req at P=16, 300k req at P=1):

| Mode | SET P=16 | GET P=16 | SET vs no persistence | SET P=1 | GET P=1 |
|------|---------:|---------:|----------------------:|--------:|--------:|
| Ember (no persistence) | **6,489,848** | **13,433,560** | 100% | **1,234,757** | 1,349,616 |
| Ember (plaintext AOF `everysec`) | **5,450,330** | 8,120,382 | 84.0% (-16.0%) | 1,187,222 | **1,459,091** |
| Ember (AES-256-GCM AOF `everysec`) | **4,498,278** | 9,326,497 | 69.3% (-17.5% vs plain AOF) | 1,163,941 | 1,207,351 |
| Redis (no persistence) | 2,077,444 | 2,302,621 | 100% | 392,680 | 407,209 |
| Redis (plaintext AOF `everysec`) | 1,086,660 | 2,283,360 | 52.3% (-47.7%) | - | - |

Even with full AES-256-GCM encryption at rest (`SecretBytes` + per-file HKDF + stateful AES-GCM + hardware CLMUL CRC32), Ember writes **4.14x faster than Redis with plaintext AOF** at P=16 (`4.50M` vs `1.09M`) and keeps ~94% of unpersisted write throughput at P=1 (`1.16M` vs `1.23M`).

## Memory usage

Per-item memory footprint measured sequentially with the same Python loader across 100,000 items of each type (reporting `INFO memory` delta / OS RSS delta per item):

| Data type | Ember (16sh) | Ember `v0.5.0` | Redis 7.4.12 | Dragonfly 2.2.1 |
|-----------|-------------:|---------------:|-------------:|----------------:|
| String (64B) | 134 B *(140 B RSS Δ)* | 250 B *(271 B RSS Δ)* | 147 B *(147 B RSS Δ)* | **48 B** *(59 B RSS Δ)* |
| String (64B, `allkeys-lru`) | 134 B *(137 B RSS Δ)* | *(384 B RSS Δ)* | - | - |
| Hash (5 fields) | 110 B *(116 B RSS Δ)* | 246 B *(274 B RSS Δ)* | 131 B *(131 B RSS Δ)* | **64 B** *(80 B RSS Δ)* |
| Set (5 members) | **85 B** *(86 B RSS Δ)* | *(274 B RSS Δ)* | 99 B *(102 B RSS Δ)* | 248 B *(265 B RSS Δ)* |
| Sorted set (100k members) | 76 B *(81 B RSS Δ)* | 152 B *(167 B RSS Δ)* | 97 B *(105 B RSS Δ)* | **54 B** *(59 B RSS Δ)* |
| Vector (128d, M=16, `F32` / `F16` / `Q8`) | 1,275 / 1,024 / **886 B** *(RSS Δ)* | ~1,830 B *(RSS Δ)* | - | - |

Direct-append `ValueSlab` (`src/slab.pith`), 1-byte compact listpack lengths, packed `ZBlock` sorted sets, and Swiss-table `random_key()` LRU cut per-item RAM by 48% to 69% across all types with zero `unsafe` code. Ember uses less RAM than Redis 7.4.12 across all four measured data types and 3.08x less RAM than Dragonfly on 5-member sets (`86 B` vs `265 B` RSS), while Dragonfly's Dashtable keeps the lowest footprint on strings, hashes, and sorted sets.

## Vector similarity

Ember (pure-Pith SIMD HNSW, 0 `unsafe`, zero C++ dependencies) vs ChromaDB vs pgvector (PostgreSQL 18) vs Qdrant `v1.20.4`. All systems were tested with 100k random 128-dim unit vectors, cosine metric, k=10 kNN search, and HNSW parameters `M=16`, `ef_construction=64`. Loaded memory was measured with all 100k vectors and the HNSW index in RAM before teardown.

| Metric | Ember `Q8` (1 key, RESP) | Ember `F32` (1 key, RESP) | Ember `F32` (1 key, gRPC) | Ember `Q8` (16 parts, `VSIM_MULTI`) | Ember `F32` (16 parts, `VSIM_MULTI`) | ChromaDB | pgvector (pg18) | Qdrant v1.20.4 |
|--------|-------------------------:|--------------------------:|--------------------------:|------------------------------------:|-------------------------------------:|---------:|----------------:|---------------:|
| Insert (vectors/sec) | 2,881 | 2,632 | 2,612 | 33,751 | **45,540** | 10,950 | 388 *(376 w/ idx)* | 41,906 |
| Query (queries/sec) | **2,805** | 2,081 | 1,650 | 1,145 | 894 | 1,291 | 2,000 | 671 |
| Query p99 (ms) | **0.47** | 0.59 | 0.85 | 1.26 | 1.44 | 1.12 | 0.68 | 1.95 |
| Loaded memory | **84.5 MiB** | 121.6 MiB | 140.9 MB | - | - | 159 MB | 193 MB | 1,107 MB |

### Quantization and parallel `VSIM_MULTI` breakdown (100k x 128d, M=16, ef=64)

| Mode | Loaded RSS | RSS / vector | INFO / vector | Insert (vec/s) | Query (qps) | Query p99 | vs sequential `VSIM` |
|------|-----------:|-------------:|--------------:|---------------:|------------:|----------:|---------------------:|
| `F32` (1 key, `bench-vector.py` gRPC) | 140.9 MB | - | 853 B | 2,612 | 1,650 | 0.85ms | - |
| `F32` (1 key, `bench-vector.py` RESP p=4) | 137.4 MB | - | 853 B | 2,249 | 1,616 | 0.82ms | - |
| `F32` (1 key, RESP) | 121.61 MiB | 1,275.2 B | 850.7 B | 2,632 | 2,081 | 0.59ms | - |
| `F16` (1 key, RESP) | 97.68 MiB | 1,024.3 B | 594.7 B | 2,126 | 1,916 | 0.70ms | - |
| `Q8` (1 key, RESP) | **84.46 MiB** | **885.6 B** | **466.7 B** | 2,881 | **2,805** | **0.47ms** | - |
| `Q8` (16 partitions, `VSIM_MULTI`) | - | - | - | 33,751 | **1,145** | **1.26ms** | **5.8x** (`196` seq) |
| `F32` (16 partitions, `VSIM_MULTI`) | - | - | - | **45,540** | 894 | 1.44ms | **5.8x** (`155` seq) |

Packed 64-vector pages, in-place bounded layer-0 neighbor arrays, and lazy upper-layer allocations cut `F32` RSS from `183 MB` (`v0.5.0`) to `121.6 MiB` (`137` to `141 MB` total process RSS) and raised single-key `F32` query speed to `2,081` qps (`0.59ms` p99), edging past pgvector (`2,000` qps, `0.68ms` p99).

Real `Q8` scalar quantization cuts memory further to `84.5 MiB` (`13x` less RAM than Qdrant) and reaches `2,805` qps (`0.47ms` p99). `F16` reaches `1,916` qps (`0.70ms` p99) in `97.7 MiB`. On clustered 5k x 128d embeddings, `recall@10` holds within 0.8 points of `F32` (`85.0%` `F32`, `84.2%` `Q8`, `83.5%` `F16`), and hybrid `VSIM ... FILTER` at 5% selectivity runs at `8,942` qps with 100% predicate accuracy.

Across 16 sharded keys, parallel bulk insert reaches `45,540` vec/s (`F32`, ahead of Qdrant's `41,906` vec/s), and server-side green-task scatter-gather (`VSIM_MULTI`) lifts sharded queries from `119` qps (`v0.5.0`) to `1,145` qps (`Q8`, `1.26ms` p99).

## gRPC vs RESP3, pub/sub, protobuf, and stress

### gRPC vs RESP3 (`bench/bench-grpc.py`, 100k req, 64B, Python clients)

| Test | ops/sec | p50 (ms) | p99 (ms) |
|------|--------:|---------:|---------:|
| RESP3 SET (sequential) | 69,564 | 0.014 | 0.016 |
| RESP3 GET (sequential) | 70,724 | 0.014 | 0.016 |
| RESP3 SET (pipelined, batch=100) | 229,000 | 0.004 | 0.005 |
| RESP3 GET (pipelined, batch=100) | **344,742** | **0.003** | **0.003** |
| gRPC SET (unary) | 25,368 | 0.037 | 0.060 |
| gRPC GET (unary) | 22,644 | 0.045 | 0.066 |

### Pub/sub fan-out (`bench/bench-pubsub.py`, 10k msgs)

| Test | Pub msg/s | Fan-out msg/s | p99 (ms) |
|------|----------:|--------------:|---------:|
| 1 sub, 64B, SUBSCRIBE | **47,528** | 47,528 | 0.066 |
| 10 sub, 64B, SUBSCRIBE | 10,137 | 101,368 | 0.611 |
| 100 sub, 64B, SUBSCRIBE | 1,052 | **105,188** | 6.856 |
| 1 sub, 1KB, SUBSCRIBE | 47,083 | 47,083 | **0.054** |
| 10 sub, 1KB, SUBSCRIBE | 9,659 | 96,589 | 0.639 |
| 100 sub, 1KB, SUBSCRIBE | 1,010 | 100,984 | 7.131 |
| 10 sub, 64B, PSUBSCRIBE | 9,874 | 98,736 | 0.630 |
| 100 sub, 64B, PSUBSCRIBE | 1,009 | 100,871 | 7.050 |

### Protobuf storage overhead (`bench/bench-proto.py`, 100k req, 28B `bench.User`)

| Test | ops/sec | p50 (ms) | p99 (ms) |
|------|--------:|---------:|---------:|
| Raw SET | 70,116 | 0.014 | 0.016 |
| PROTO.SET | 65,279 | 0.015 | 0.017 |
| Raw GET | 70,953 | 0.014 | 0.015 |
| PROTO.GET | 67,235 | 0.015 | 0.017 |
| PROTO.GETFIELD | 66,091 | 0.015 | 0.017 |
| PROTO.SETFIELD | 64,751 | 0.015 | 0.017 |

Server-side schema validation and field access add 5.2% (`GET`) to 6.9% (`SET`) overhead over raw `SET` and `GET` (1 µs p50 delta).

### Large values, eviction, and connection storm (`ember-cli benchmark`, P=16, 50 clients)

| Test | SET (ops/sec) | GET (ops/sec) |
|------|--------------:|--------------:|
| 64B (P=16) | 6,413,928 | 14,579,986 |
| 256B (P=16) | 5,338,485 | 11,744,219 |
| 1KB (P=16) | 3,092,130 | 8,668,282 |
| 4KB (P=16) | 1,515,156 | 4,141,339 |
| 16KB (P=16) | 446,939 | 976,769 |
| 64KB (P=16) | 91,976 | 233,453 |
| 32MB `allkeys-lru` eviction (256B, P=16) | 4,471,401 | 11,253,823 |
| 32MB `allkeys-lru` eviction (256B, P=1) | 996,488 | - |
| 100 / 500 / 1,000 clients SET (64B, P=16) | **4.65M / 3.76M / 3.41M** | - |

## Hot-path microbenchmarks

Measured with `make bench-micro` (`src/bench_micro.pith`, LLVM `--release`, `PITH_CPU=native`):

| Benchmark | Latency |
|-----------|--------:|
| `parse_request/ping` | 65.57 ns/op |
| `parse_request/get` | 94.98 ns/op |
| `parse_request/set_64B` | 122.81 ns/op |
| `resp3_serialize/simple_ok` | **1.15 ns/op** |
| `resp3_serialize/bulk_64B` | **4.78 ns/op** |
| `keyspace_get/64B` | 19.54 ns/op |
| `keyspace_get_into_resp/64B` | **15.66 ns/op** |
| `keyspace_set_overwrite/64B` | 26.53 ns/op |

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
