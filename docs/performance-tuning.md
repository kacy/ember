# Performance tuning

Most Ember deployments run well on defaults. When throughput or latency falls short, the usual causes are pipeline depth, client connection behavior, key layout, shard count, or a tight memory limit.

## Shard count

By default, Ember runs one shard per logical CPU core (`std::thread::available_parallelism()`). Override it when your hardware or container topology warrants it:

```bash
# cli
ember-server --shards 8

# config file
shards = 8
```

Guidelines:

- Inside a container with a CPU quota, set `shards` explicitly to match the allocated cores so Ember does not spawn shards for the entire host.
- On multi-socket or multi-CCD CPUs (such as a 16-core / 32-thread dual-CCD Ryzen 9 9950X), pinning `shards` to one L3 cache domain (for example `--shards 8`) can outperform using every logical thread, peaking at `6.96M` SET/s and `11µs` p99 compared to `4.78M` SET/s at 32 shards in local benchmarks.
- Keep `shards` constant across restarts when persistence is enabled, because each shard owns its own `.aof` and `.snap` files.

## Pipeline depth

Pipeline depth is usually the biggest throughput lever. Sending one command per round trip leaves shards mostly idle waiting on network I/O; batching commands lets the connection handler group requests per shard and dispatch them in batches.

Reference numbers from `ember-cli benchmark` (64B values, 50 clients, Ryzen 9 9950X, 32 shards; see [bench/README.md](../bench/README.md) for full `memtier_benchmark` and shard-scaling tables):

| Pipeline depth | SET throughput | GET throughput | Notes |
|---|---:|---:|---|
| `P=1` | ~869k ops/s | ~879k ops/s | Lowest latency (`689k-696k` ops/s on `memtier_benchmark`, 48c) |
| `P=4` | ~2.44M ops/s | ~2.52M ops/s | Strong gain with modest batching |
| `P=16` | ~4.72M ops/s | ~4.97M ops/s | General throughput sweet spot (`3.86M` SET / `4.14M` GET on `memtier_benchmark`, `0.45-0.48ms` p99) |
| `P=64` | ~6.71M ops/s | ~6.13M ops/s | Higher in-flight memory; peak for large batches |
| `P=256` | ~1.96M ops/s | ~3.32M ops/s | Degrades due to cross-shard channel-batching fan-out |

Use `P=1` when tail latency matters most, `P=4` to `P=16` for bulk writes and cache warmups, and avoid very deep pipelines (`P>=256`) unless you measure a gain on your own workload.

`max-pipeline-depth` (default `10000`) caps how many commands one connection can buffer at once. Leave it alone unless you need to bound noisy clients further.

## Connection behavior

Poor client connection habits hurt latency and memory even on a fast server:

- Reuse connections through a bounded client-side pool instead of connecting per request.
- Keep `idle-timeout-secs` (default `300`) enabled so leaked or idle clients are closed.
- Tune `maxclients` (default `10000`) to match real concurrency; idle connections still hold read buffers.

Check connection health with `INFO clients` (`connected_clients`, `max_clients`), `/metrics` gauge `ember_connections_active`, and `/metrics` counter `ember_connections_rejected`. If `ember_connections_active` keeps rising while request rate stays flat, check client services for connection leaks.

## Memory tuning and key shape

Shorter keys are often the simplest memory win. Keys up to 24 bytes stay inline inside `CompactString` with zero heap allocation; longer keys allocate on the heap for every entry.

Approximate footprints from local memory benchmarks:

- Strings are the cheapest type (~200 B/key for short keys and 64B values).
- Small hashes (up to 32 fields) use a packed byte buffer (~235 B/key for 5-field hashes) before promoting to an `IndexMap`.
- Sorted sets use a dual-indexed `BlockList` + `AHashMap` (~115 B/member).
- HyperLogLog keys stay sparse (up to 4 KiB for 1,024 non-zero registers) before promoting to a fixed 12 KiB packed dense array.
- Very large single-key collections amplify memory spikes and tail latency.

In practice, keep key names short and consistent (24 bytes or less where practical), group related small attributes into hashes, set TTLs on cache keys, and compare tracked vs resident memory with `INFO memory` and `ember_memory_used_bytes`.

## Key layout for sharding

Ember routes keys by hashing their `{tag}` hash tag (or the full key when no tag is present). If related keys land on different shards, multi-key operations fan out across shards, and `RENAME`, `RENAMENX`, and `COPY` return an error.

Use hash tags when you want related keys on the same shard:

```text
{user:1234}:profile
{user:1234}:prefs
{user:1234}:sessions
```

Co-locating related keys keeps `MGET`/`MSET` on one shard and makes `MULTI`/`EXEC` transactions over those keys single-shard atomic.

Avoid unbounded O(N) reads on large collections: use `SSCAN`, `HSCAN`, and `ZSCAN` instead of `SMEMBERS`, `HGETALL`, or `LRANGE 0 -1` when collections grow large.

## Benchmarking your workload

Use the built-in benchmark tool to measure your actual payload sizes and pipeline depths:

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

`memtier_benchmark` and `redis-benchmark` also work directly against Ember. Redis 7's `redis-benchmark` uses a 250 ms timer loop that can clip throughput above 1-2M ops/s on fast CPUs, so prefer `memtier_benchmark` or `ember-cli benchmark` for multi-million ops/s tests.

When evaluating results, warm the keyspace before measuring read latency, size `--keyspace` large enough to avoid hitting only a handful of hot keys, and track p99 latency alongside ops/sec.

## Quick tuning checklist

When Ember runs slower than expected, check these in order:

1. Are clients pipelining commands?
2. Does `shards` match the available CPU cores (or a single L3 cache domain on multi-CCD CPUs)?
3. Are clients pooling connections instead of reconnecting per request?
4. Are large O(N) commands showing up in `SLOWLOG GET`?
5. Are key names and values sized reasonably?
6. Is your benchmark hitting a realistic keyspace instead of a single hot key?
