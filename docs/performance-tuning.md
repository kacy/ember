# Performance tuning

Most Ember deployments run well on defaults. When throughput or latency falls short, the usual causes are pipeline depth, client connection behavior, key layout, shard count, or a tight memory limit.

## Shard count

By default, Ember creates one shard per logical CPU (`std.os.cpu_count()`). Override it with `--shards` (or `EMBER_SHARDS`) when your hardware or container topology warrants it:

```bash
# CLI flag
ember-server --shards 16

# environment variable
EMBER_SHARDS=16 ember-server
```

Guidelines:

- Inside a container with a CPU quota, set `--shards` explicitly to match the allocated cores so Ember does not partition across the host's full logical core count.
- Under heavy concurrent pipelined traffic (`P=16` to `P=256`), higher shard counts (`16` to `64`) reduce per-shard lock contention and scale throughput monotonically: on a 16-core / 32-thread Ryzen 9 9950X, `ember-cli benchmark` (64B, P=16, 50c) scales from `1.55M / 1.59M` ops/s at 1 shard to `7.53M / 8.17M` at 16 shards and `7.96M / 8.61M` (`12µs` / `9µs` p99) at 64 shards.
- Keep `--shards` constant across restarts when persistence is enabled, because each shard owns its own `.aof` and `.snap` files (a manifest file guards against accidental mismatches).

## Pipeline depth

Pipeline depth is usually the biggest throughput lever. Sending one command per round trip leaves the server waiting on network I/O; batching commands lets the connection handler amortize socket reads/writes and shard lock acquisition across pipelined batches.

Reference numbers from `ember-cli benchmark` (64B values, 50 clients, Ryzen 9 9950X, 16 shards unless noted; see [bench/README.md](../bench/README.md) for full `memtier_benchmark` and competitor tables):

| Pipeline depth | SET throughput | GET throughput | Notes |
|---|---:|---:|---|
| `P=1` | ~932k ops/s | ~903k ops/s | Lowest latency (`999k` SET / `1.05M` GET on `memtier_benchmark`, `0.09ms` p99) |
| `P=4` | ~3.15M ops/s | ~2.41M ops/s | Strong gain with modest batching |
| `P=16` | ~7.74M ops/s | ~8.30M ops/s | General throughput sweet spot (`7.14M` SET / `7.89M` GET on `memtier_benchmark`, `0.17–0.18ms` p99) |
| `P=64` | ~11.54M ops/s | ~12.34M ops/s | High-throughput bulk batching (`8µs` p99) |
| `P=256` (16 shards) | ~13.28M ops/s | ~14.16M ops/s | Saturates 16 shards (`5–6µs` p99) |
| `P=256` (64 shards) | ~17.45M ops/s | ~20.41M ops/s | Peak pipelined throughput (`4–5µs` p99) |

Use `P=1` when single-request tail latency matters most, and `P=4` to `P=64` for bulk writes, cache warmups, and high-throughput fan-in.

## Connection behavior

Poor client connection habits hurt latency and memory even on a fast server:

- Reuse connections through a bounded client-side pool instead of connecting per request.
- Ember handles high concurrency cleanly (sustaining `7.63M` SET/s at 1,000 concurrent pipelined clients in stress benchmarks), but idle connections still hold read buffers, so size `--max-clients` (`EMBER_MAX_CLIENTS`, default `10000`) to match real concurrency.
- On Linux multi-process or high-accept workloads, pass `--reuse-port` (`EMBER_REUSE_PORT=true`) to enable `SO_REUSEPORT`.

Check connection health with `INFO clients` (`connected_clients`, `max_clients`), `/metrics` gauge `ember_connections_active`, and `/metrics` counter `ember_connections_rejected`. If `ember_connections_active` keeps rising while request rate stays flat, check client services for connection leaks.

## Memory tuning and key shape

Approximate footprints from local 100k-item benchmarks (16 shards):

- Strings: `~250 B/key` (`~271 B` OS RSS delta for short keys and 64B values).
- Small hashes (up to 32 fields): packed inline listpack (`~246 B/key` for 5-field hashes) before promoting to a Swiss-table `Map`.
- Sorted sets: dual-indexed `BlockList` + Swiss-table `Map` (`~152 B/member`).
- HyperLogLog keys: sparse list (up to 4 KiB) auto-promoting to a fixed `12 KiB` packed dense register array.
- Vector sets (128-dim cosine, `M=16`): `~753 B/vector` tracked (`~183–185 MB` RSS for 100k vectors + HNSW graph).

In practice, keep key names short and consistent, group related small attributes into hashes, set TTLs on cache keys, and compare tracked vs resident memory with `INFO memory` and `ember_memory_used_bytes`.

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

`memtier_benchmark` and `redis-benchmark` also work directly against Ember. Redis 7's `redis-benchmark` uses a 250 ms timer loop that clips throughput above 1–2M ops/s on fast CPUs, so prefer `memtier_benchmark` or `ember-cli benchmark` for multi-million ops/s tests.

When evaluating results, warm the keyspace before measuring read latency, size `--keyspace` large enough to avoid hitting only a handful of hot keys, and track p99 latency alongside ops/sec.

## Quick tuning checklist

When Ember runs slower than expected, check these in order:

1. Are clients pipelining commands?
2. Does `--shards` match the available CPU cores (or `16`–`64` under heavy concurrency)?
3. Are clients pooling connections instead of reconnecting per request?
4. Are large O(N) commands showing up in `SLOWLOG GET`?
5. Are key names and values sized reasonably?
6. Is your benchmark hitting a realistic keyspace instead of a single hot key?
