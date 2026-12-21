# performance tuning

most ember deployments run well on defaults. when throughput or latency is off, the usual causes are pipeline depth, client connection behavior, key layout, shard count, or a tight memory limit.

## shard count

by default, ember runs one shard per logical CPU core (`std::thread::available_parallelism()`). override it when your hardware or container topology warrants it:

```bash
# cli
ember-server --shards 8

# config file
shards = 8
```

guidelines:

- inside a container with a CPU quota, set `shards` explicitly to match the allocated cores so ember does not spawn shards for the entire host
- on multi-socket or multi-CCD CPUs (such as a 16-core / 32-thread dual-CCD Ryzen 9 9950X), pinning `shards` to one L3 cache domain (for example `--shards 8`) can outperform using every logical thread (peaking at `6.96M` SET/s and `11µs` p99 vs `4.78M` SET/s at 32 shards in local benchmarks)
- keep `shards` constant across restarts when persistence is enabled, because each shard owns its own `.aof` and `.snap` files

## pipeline depth

pipeline depth is usually the biggest throughput lever. sending one command per round trip leaves shards mostly idle waiting on network I/O; batching commands lets the connection handler group requests per shard and dispatch them in batches.

reference numbers from `ember-cli benchmark` (64B values, 50 clients, Ryzen 9 9950X, 32 shards; see [bench/README.md](../bench/README.md) for full `memtier_benchmark` and shard-scaling tables):

| pipeline depth | SET throughput | GET throughput | notes |
|---|---:|---:|---|
| `P=1` | ~869k ops/s | ~879k ops/s | lowest latency (`689k-696k` ops/s on `memtier_benchmark`, 48c) |
| `P=4` | ~2.44M ops/s | ~2.52M ops/s | strong gain with modest batching |
| `P=16` | ~4.72M ops/s | ~4.97M ops/s | general throughput sweet spot (`3.86M` SET / `4.14M` GET on `memtier_benchmark`, `0.45-0.48ms` p99) |
| `P=64` | ~6.71M ops/s | ~6.13M ops/s | higher in-flight memory; peak for large batches |
| `P=256` | ~1.96M ops/s | ~3.32M ops/s | degrades due to cross-shard channel-batching fan-out |

use `P=1` when tail latency matters more than raw throughput, `P=4` to `P=16` for bulk writes and cache warmups, and avoid very deep pipelines (`P>=256`) unless you measure a real gain on your workload.

`max-pipeline-depth` (default `10000`) caps how many commands one connection can buffer at once. leave it alone unless you need to bound noisy clients further.

## connection behavior

poor client connection habits hurt latency and memory even on a fast server:

- reuse connections through a bounded client-side pool instead of connecting per request
- keep `idle-timeout-secs` (default `300`) enabled so leaked or idle clients are closed
- tune `maxclients` (default `10000`) to match real concurrency; idle connections still hold read buffers

check connection health with:

- `INFO clients` (`connected_clients`, `max_clients`)
- `/metrics` gauge `ember_connections_active`
- `/metrics` counter `ember_connections_rejected`

if `ember_connections_active` keeps rising while request rate stays flat, check client services for connection leaks.

## memory tuning and key shape

shorter keys are often the simplest memory win. keys up to 24 bytes stay inline inside `CompactString` with zero heap allocation; longer keys allocate on the heap for every entry.

rough guidelines from local memory benchmarks:

- strings are the cheapest type (~200 B/key for short keys and 64B values)
- small hashes (up to 32 fields) use a packed byte representation (~235 B/key for 5-field hashes) before promoting to an `IndexMap`
- sorted sets use a dual-indexed `BlockList` + `AHashMap` (~115 B/member)
- large collections are convenient, but giant single-key collections increase memory spikes and latency

in practice:

- keep key names short and consistent (ideally 24 bytes or less)
- group related small attributes into hashes where appropriate
- set TTLs on cache keys and check tracked vs resident memory with `INFO memory` and `ember_memory_used_bytes`

## key layout for sharding

ember routes keys by hashing their `{tag}` hash tag (or the full key when no tag is present). if related keys land on different shards, multi-key operations fan out across shards, and `RENAME`/`RENAMENX`/`COPY` return an error.

use hash tags when you want related keys on the same shard:

```text
{user:1234}:profile
{user:1234}:prefs
{user:1234}:sessions
```

co-locating related keys keeps `MGET`/`MSET` on one shard and makes `MULTI`/`EXEC` transactions over those keys single-shard atomic.

avoid unbounded O(N) reads on large collections: use `SSCAN`, `HSCAN`, and `ZSCAN` instead of `SMEMBERS`, `HGETALL`, or `LRANGE 0 -1` when collections can grow large.

## benchmarking your workload

use the built-in benchmark tool to measure your actual payload sizes and pipeline depths:

```bash
# standard GET/SET run
ember-cli benchmark -t set,get -P 16 -c 50

# other data types
ember-cli benchmark -t lpush,sadd,zadd,hset,hget -P 16

# larger payloads
ember-cli benchmark -d 1024 -P 16

# realistic keyspace size
ember-cli benchmark -t get,set --keyspace 1000000
```

`memtier_benchmark` and `redis-benchmark` also work directly against ember (note that Redis 7's `redis-benchmark` uses a 250 ms timer loop that can clip throughput above 1-2M ops/s on fast CPUs, so prefer `memtier_benchmark` or `ember-cli benchmark` for multi-million ops/s tests).

when evaluating results:

- warm the keyspace before measuring read latency
- size `--keyspace` to avoid testing only a handful of hot keys
- track p99 latency alongside ops/sec

## quick tuning checklist

when ember is slower than expected, check these in order:

1. are clients pipelining commands?
2. does `shards` match the available CPU cores (or a single L3 cache domain on multi-CCD CPUs)?
3. are clients pooling connections instead of reconnecting?
4. are large O(N) commands showing up in `SLOWLOG GET`?
5. are key names and values sized reasonably?
6. is your benchmark testing a realistic keyspace rather than one hot key?
