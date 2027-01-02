<p align="center">
  <img src="assets/ember-logo.svg" alt="Ember" width="280">
</p>

<p align="center">
  <a href="https://github.com/kacy/ember/actions"><img src="https://github.com/kacy/ember/workflows/ci/badge.svg" alt="build status"></a>
  <img src="https://img.shields.io/badge/pith-0.2.21%2B-orange.svg" alt="pith version">
  <img src="https://img.shields.io/badge/unsafe-0%20blocks-brightgreen.svg" alt="zero unsafe">
  <a href="https://github.com/kacy/ember/blob/main/LICENSE"><img src="https://img.shields.io/badge/license-Apache%202.0-blue.svg" alt="license"></a>
  <a href="https://charts.emberdb.com"><img src="https://img.shields.io/badge/helm-charts.emberdb.com-0f1689.svg" alt="helm chart"></a>
  <a href="https://github.com/kacy/homebrew-ember"><img src="https://img.shields.io/badge/homebrew-kacy%2Fember-f9a825.svg" alt="homebrew"></a>
</p>

# Ember

Ember is a low-latency, memory-safe cache written in [Pith](https://pithlang.org). It speaks RESP3 on port `6379`, works with `redis-cli` and existing Redis client libraries, and compiles HTTP/2 gRPC, SIMD HNSW vector search, protobuf storage, and AES-256-GCM encryption at rest into a single binary with zero `unsafe` blocks.

## Overview

### Data types and commands

- Strings: `GET`, `SET` (`NX`/`XX`/`EX`/`PX`/`EXAT`/`PXAT`/`KEEPTTL`/`IFEQ`/`IFNE`/`GET`), `MGET`, `MSET`, `MSETNX`, `INCR`/`DECR`, `INCRBY`/`DECRBY`, `INCRBYFLOAT`, `APPEND`, `STRLEN`, `GETRANGE`/`SUBSTR`, `SETRANGE`, `GETSET`, `GETDEL`, `GETEX`, `SETNX`, `SETEX`, `PSETEX`
- Lists: `LPUSH`, `LPUSHX`, `RPUSH`, `RPUSHX`, `LPOP`, `RPOP`, `LRANGE`, `LLEN`, `LINDEX`, `LSET`, `LTRIM`, `LINSERT`, `LREM`, `LPOS`, `LMOVE`, `LMPOP`, `BLPOP`, `BRPOP`, `BLMOVE`
- Sorted sets: `ZADD` (`NX`/`XX`/`GT`/`LT`/`CH`), `ZREM`, `ZSCORE`, `ZMSCORE`, `ZRANK`, `ZREVRANK`, `ZRANGE`, `ZREVRANGE`, `ZRANGEBYSCORE`, `ZREVRANGEBYSCORE`, `ZRANGEBYLEX`, `ZREVRANGEBYLEX`, `ZLEXCOUNT`, `ZREMRANGEBYRANK`/`SCORE`/`LEX`, `ZINCRBY`, `ZCOUNT`, `ZPOPMIN`, `ZPOPMAX`, `BZPOPMIN`, `BZPOPMAX`, `ZCARD`, `ZSCAN`, `ZUNION`, `ZINTER`, `ZDIFF`, `ZUNIONSTORE`, `ZINTERSTORE`, `ZDIFFSTORE`, `ZMPOP`, `ZRANDMEMBER`
- Geospatial: `GEOADD` (`NX`/`XX`/`CH`), `GEOPOS`, `GEODIST`, `GEOHASH`, `GEOSEARCH`, `GEOSEARCHSTORE`, `GEORADIUS`/`GEORADIUS_RO`, `GEORADIUSBYMEMBER`/`GEORADIUSBYMEMBER_RO`
- Hashes: `HSET`, `HSETNX`, `HMSET`, `HGET`, `HGETALL`, `HDEL`, `HEXISTS`, `HLEN`, `HINCRBY`, `HINCRBYFLOAT`, `HKEYS`, `HVALS`, `HMGET`, `HSCAN`, `HRANDFIELD`, and Redis 7.4/8.0 per-field TTLs (`HEXPIRE`/`HPEXPIRE`/`HEXPIREAT`/`HPEXPIREAT`, `HTTL`/`HPTTL`, `HEXPIRETIME`/`HPEXPIRETIME`, `HPERSIST`, `HSETEX`, `HGETEX`, `HGETDEL`)
- Sets: `SADD`, `SREM`, `SMEMBERS`, `SISMEMBER`, `SCARD`, `SMISMEMBER`, `SUNION`, `SINTER`, `SDIFF`, `SUNIONSTORE`, `SINTERSTORE`, `SDIFFSTORE`, `SRANDMEMBER`, `SPOP`, `SSCAN`, `SMOVE`, `SINTERCARD`
- Bitmaps: `GETBIT`, `SETBIT`, `BITCOUNT`, `BITPOS`, `BITOP`
- HyperLogLog: `PFADD`, `PFCOUNT`, `PFMERGE` (14-bit precision, compact sparse representation auto-promoting to a 12 KiB packed dense array, single-shard and cross-shard support)
- Keys, CAS, and lifecycle: `DEL`, `DELEX` (`IFEQ`/`IFNE`), `UNLINK`, `EXISTS`, `EXPIRE`/`PEXPIRE`/`EXPIREAT`/`PEXPIREAT` (`NX`/`XX`/`GT`/`LT`), `EXPIRETIME`, `PEXPIRETIME`, `TTL`, `PTTL`, `PERSIST`, `RATELIMIT` (atomic GCRA), `TYPE`, `SCAN`, `KEYS`, `RENAME`, `RENAMENX`, `COPY`, `TOUCH`, `RANDOMKEY`, `SORT`, `OBJECT ENCODING`/`REFCOUNT`, `WAIT`
- Transactions and pub/sub: `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH`, `SUBSCRIBE`, `UNSUBSCRIBE`, `PSUBSCRIBE`, `PUNSUBSCRIBE`, `PUBLISH`, `SSUBSCRIBE`, `SUNSUBSCRIBE`, `SPUBLISH`, `PUBSUB` (`CHANNELS`, `NUMSUB`, `NUMPAT`, `SHARDCHANNELS`, `SHARDNUMSUB`)
- Server and ACLs: `HELLO` (`2`/`3`, `AUTH`, `SETNAME`), `PING`, `ECHO`, `INFO` (7 sections), `DBSIZE`, `FLUSHDB`, `FLUSHALL`, `MEMORY USAGE`, `BGSAVE`, `BGREWRITEAOF`, `AUTH`, `QUIT`, `CONFIG GET`/`SET`/`REWRITE`, `SLOWLOG`, `CLIENT ID`/`SETNAME`/`GETNAME`/`LIST`/`KILL`, `TIME`, `LASTSAVE`, `ROLE`, `MONITOR`, `COMMAND`, and `ACL` (`SETUSER`, `GETUSER`, `DELUSER`, `LIST`, `WHOAMI`, `CAT`, `USERS`, `LOG`, `SAVE`, `LOAD`)

### Engine, durability, and security

Ember runs a sharded engine on Pith's M:N green-task scheduler, with compile-time guarded per-shard locks (`guard`/`locked`/`holding`) and zero `unsafe` blocks. Inline strings and compact collections live in a direct-append paged arena (`ValueSlab`) with 63-bit handles, lazy and active key expiration, per-shard memory accounting with Swiss-table `allkeys-lru` eviction, and graceful shutdown draining on `SIGINT`/`SIGTERM`.

Persistence writes per-shard append-only logs (AOF v6/v7) and point-in-time snapshots (`BGSAVE`, `BGREWRITEAOF`, and `--save-interval`) with hardware CRC32 checksums and atomic file commits (`fsync`, atomic rename, and directory sync). Recovery runs across shards at startup, and AES-256-GCM encryption at rest (`--encryption-key-file`) stores master keys in zeroize-on-drop `SecretBytes`.

Everything compiles into one `~9.1 MB` binary with no compile-time feature flags:

- **Cluster mode (`--cluster-enabled`):** 16,384 CRC16 hash slots, SWIM gossip over UDP with HMAC-SHA256 authentication, epoch-based failover, replication protocol v5, and live slot migration (`MIGRATE`/`RESTORE`/`ASKING`).
- **Security and observability:** `--requirepass` / `--requirepass-file`, `--aclfile`, protected mode on public binds, TLS 1.3 and mTLS (`--tls-port`), and Prometheus `/metrics` plus `/health` (`--metrics-port`).
- **Built-in extensions:** pure-Pith SIMD HNSW vector search (`VADD`, `VADD_BATCH`, `VSETATTR`, `VGETATTR`, `VSIM` with `FILTER`, `VSIM_MULTI` parallel shard search, `VREM`, `VGET`, `VCARD`, `VDIM`, `VINFO`, real `F32`/`F16`/`Q8` quantization), schema-validated protobuf storage (`--protobuf`, `PROTO.*`), and a native HTTP/2 gRPC server (`--grpc-port 6380`) with Go, Python, and TypeScript SDKs covering all 130 RPCs, bidirectional `Pipeline`, typed errors, and channel pooling.
- **`ember-cli`:** interactive REPL with autocomplete and help, `doctor` diagnostics, key `watch`, cluster subcommands, and a multi-client pipelined `benchmark` tool.

## Quickest start

```bash
# docker, no install needed
docker run -p 6379:6379 ghcr.io/kacy/ember:latest
redis-cli ping
# => PONG
```

Or use Docker Compose for a persistent single-node setup:

```bash
curl -O https://raw.githubusercontent.com/kacy/ember/main/docker-compose.yml
docker compose up -d
redis-cli ping
```

## Not supported

Several Redis subsystems are intentionally excluded:

- Lua scripting (`EVAL`, `EVALSHA`, `SCRIPT *`, `FCALL`, `FUNCTION *`) is not implemented and not planned.
- Streams (`XADD`, `XREAD`, and related commands) are not implemented; use a dedicated stream store such as Kafka or Redpanda.
- Multiple databases (`MOVE`, `SWAPDB`, and `SELECT` with non-zero indices) are not supported; Ember is single-database by design (`SELECT 0` is accepted as a no-op for client compatibility).
- `BITFIELD` and `BITFIELD_RO` are not planned.

See [docs/compatibility.md](docs/compatibility.md) for the full command support matrix.

## Notable differences from Redis

- `RENAME`, `RENAMENX`, and `COPY` require source and destination keys to hash to the same shard. Use `{tag}` hash tags to co-locate related keys.
- Transactions (`MULTI`/`EXEC`) are atomic within a single shard. Cross-shard transactions execute in order without global rollback, matching Redis Cluster.
- HyperLogLog keys (`PFADD`, `PFCOUNT`, `PFMERGE`) are stored as a first-class type (`TYPE` returns `hyperloglog` instead of `string`), so string commands like `GET` return `WRONGTYPE` on HyperLogLog keys.
- `redis-cli` connects on port `6379` (RESP3). Enable the typed gRPC API on port `6380` with `--grpc-port 6380` (or `EMBER_GRPC_PORT=6380`); it switches to TLS automatically whenever `--tls-port` is configured.

## Install

### Homebrew (macOS and Linux)

```bash
brew tap kacy/ember
brew install ember-db
```

This installs both `ember-server` and `ember-cli`.

### Install script

```bash
curl -fsSL https://emberdb.com/install | bash
```

This installs the latest `ember-server` and `ember-cli` binaries to `/usr/local/bin`. Optional flags:

```bash
# server only (skip ember-cli)
curl -fsSL https://emberdb.com/install | bash -s -- --server-only

# pin to a specific version
curl -fsSL https://emberdb.com/install | bash -s -- --version v0.5.0

# custom install directory
curl -fsSL https://emberdb.com/install | bash -s -- --prefix ~/.local/bin
```

### From source

Install the [Pith](https://pithlang.org) toolchain (`0.2.21+`), then build:

```bash
curl -fsSL https://pithlang.org/install.sh | sh
git clone https://github.com/kacy/ember
cd ember
make release
```

This compiles both `./bin/ember-server` and `./bin/ember-cli` in about 5 to 8 seconds with LLVM optimizations (`PITH_CPU=native` by default; pass `PITH_CPU=baseline` for portable binaries). Release builds require LLVM 19+ (`clang-19` / `llvm-19` on Debian/Ubuntu, `brew install llvm` on Apple silicon).

## Quickstart

```bash
# build server and cli
make release

# run the server (defaults to 127.0.0.1:6379)
./bin/ember-server

# with memory limit and eviction
./bin/ember-server --maxmemory 256M --eviction allkeys-lru

# with persistence
./bin/ember-server --data-dir ./data --appendonly

# with AES-256-GCM encryption at rest (built in)
./bin/ember-server --data-dir ./data --appendonly \
  --encryption-key-file /path/to/keyfile

# with TLS alongside plain TCP
./bin/ember-server --tls-port 6381 \
  --tls-cert-file cert.pem --tls-key-file key.pem

# with gRPC and protobuf storage enabled
./bin/ember-server --grpc-port 6380 --protobuf
```

Ember speaks RESP3, so `redis-cli` works directly, while `ember-cli` adds interactive REPL completion, `doctor` diagnostics, key `watch`, cluster subcommands, and a built-in benchmark tool.

```bash
# ember-cli: interactive REPL
ember-cli                       # starts REPL at 127.0.0.1:6379>
ember-cli -H 10.0.0.1 -p 6379   # connect to a different host
ember-cli -a mypassword         # authenticate (or set EMBER_PASSWORD / --password-file)

# one-shot mode
ember-cli SET hello world       # => OK
ember-cli GET hello             # => "world"

# health check and diagnostics
ember-cli doctor

# cluster management subcommands
ember-cli cluster info          # cluster state
ember-cli cluster nodes         # list nodes
ember-cli cluster meet 10.0.0.1 6379

# built-in benchmark
ember-cli benchmark -n 100000 -c 50 -P 16

# redis-cli works too on the same port
redis-cli SET hello world       # => OK
redis-cli GET hello             # => "world"
```

```bash
# everything below works with either ember-cli or redis-cli
SET counter 10
INCR counter                    # => (integer) 11

LPUSH mylist a b c              # => (integer) 3
LRANGE mylist 0 -1              # => 1) "c" 2) "b" 3) "a"

ZADD board 100 alice 200 bob
ZRANGE board 0 -1 WITHSCORES

HSET user:1 name alice age 30
HGETALL user:1                  # => 1) "name" 2) "alice" 3) "age" 4) "30"

SADD tags pith cache fast       # => (integer) 3
SMEMBERS tags                   # => 1) "cache" 2) "fast" 3) "pith"

PFADD visitors alice bob alice  # => (integer) 1
PFCOUNT visitors                # => (integer) 2

SET temp data EX 60
EXPIRE temp 120 GT              # => (integer) 1 (extends only if new TTL is greater)
TTL temp                        # => 120

# atomic compare-and-swap / compare-and-delete (distributed locks without Lua)
SET lock:job1 token-abc NX PX 30000
SET lock:job1 token-def IFEQ token-abc   # => OK
DELEX lock:job1 IFEQ token-def           # => (integer) 1

# atomic GCRA rate limiting: max_burst=5, 10 req per 60s
RATELIMIT rl:user:42 5 10 60
# => [0, 6, 5, -1, 6]  (allowed=0, limit=6, remaining=5, retry_after=-1, reset_after=6s)

# protocol negotiation (RESP2 / RESP3)
HELLO 3 SETNAME worker-1

SCAN 0 MATCH "user:*" COUNT 100
DBSIZE                          # => (integer) 7

# blocking list ops (work queues)
BLPOP tasks 5                   # blocks up to 5 seconds for an element
# in another terminal: LPUSH tasks job1 => unblocks with ["tasks", "job1"]

# transactions
MULTI
SET account:a 100
SET account:b 200
EXEC                            # => [OK, OK]

# TLS
ember-cli -p 6381 --tls --tls-insecure PING
```

## Clustering

Ember distributes keys across 16,384 hash slots using CRC16. Each primary owns a non-overlapping set of slots. SWIM gossip propagates membership, health, and slot ownership, config epochs settle conflicting slot claims, and `MOVED`/`ASK` redirects keep clients routed to the right node during normal traffic and live slot migration.

### Quickstart

The fastest way to run a 3-node cluster locally:

```bash
make cluster
```

This builds the release binaries if needed, starts three nodes on ports `6379`, `6380`, and `6381`, joins them, and divides all 16,384 hash slots evenly.

To start a 3-node cluster manually:

```bash
# start three cluster nodes without --cluster-bootstrap so slots stay unassigned
./bin/ember-server --port 7001 --cluster-enabled --data-dir ./data/node-a
./bin/ember-server --port 7002 --cluster-enabled --data-dir ./data/node-b
./bin/ember-server --port 7003 --cluster-enabled --data-dir ./data/node-c

# join nodes B and C into A
ember-cli -p 7002 cluster meet 127.0.0.1 7001
ember-cli -p 7003 cluster meet 127.0.0.1 7001

# assign non-overlapping slot ranges across all three nodes
ember-cli -p 7001 cluster addslotsrange 0 5460
ember-cli -p 7002 cluster addslotsrange 5461 10922
ember-cli -p 7003 cluster addslotsrange 10923 16383
```

`--cluster-bootstrap` spins up a single-node cluster owning all 16,384 slots immediately.

Verify the cluster:

```bash
ember-cli -p 7001 cluster info      # cluster_state:ok, cluster_slots_assigned:16384
ember-cli -p 7002 cluster nodes     # 3 nodes, each with its slot range
```

Clients that support Redis Cluster mode (including `redis-cli --cluster`) follow `MOVED` and `ASK` redirects automatically.

Stop the local cluster and clean up:

```bash
make cluster-stop   # SIGTERM the nodes, keep data
make cluster-clean  # stop + delete ./data/cluster/
```

### Cluster commands

| Command | Description |
|---------|-------------|
| `CLUSTER INFO` | Cluster state, slot counts, and node count |
| `CLUSTER NODES` | List all known nodes with their slot ranges |
| `CLUSTER SLOTS` | Slot-to-node mapping in array form |
| `CLUSTER KEYSLOT key` | Return the hash slot for a key |
| `CLUSTER MYID` | Return this node's ID |
| `CLUSTER MEET host port` | Join another node into the cluster |
| `CLUSTER ADDSLOTS slot [slot ...]` | Assign slots to this node |
| `CLUSTER ADDSLOTSRANGE start end` | Assign a contiguous slot range to this node |
| `CLUSTER DELSLOTS slot [slot ...]` | Remove slot assignments from this node |
| `CLUSTER FORGET node-id` | Remove a node from the cluster view |
| `CLUSTER REPLICATE node-id` | Configure this node as a replica of a primary |
| `CLUSTER REPLICAS node-id` | List replicas replicating a primary |
| `CLUSTER FAILOVER [FORCE\|TAKEOVER]` | Promote a replica to primary |
| `CLUSTER SETSLOT slot IMPORTING\|MIGRATING\|NODE\|STABLE ...` | Manage slot migration state |
| `CLUSTER COUNTKEYSINSLOT slot` | Count keys owned by a slot on this node |
| `CLUSTER GETKEYSINSLOT slot count` | List keys in a slot (used during migration) |
| `MIGRATE host port key db timeout [COPY] [REPLACE] [AUTH pw \| AUTH2 user pw]` | Move a key to another cluster node |
| `RESTORE key ttl payload` | Receive a migrated key |
| `ASKING` | Tell the server to honor an `ASK` redirect for the next command |

See [ARCHITECTURE.md](ARCHITECTURE.md) for how clustering works under the hood (gossip, config epochs, hash slots, replication, and migration).

## Protobuf storage

Ember can store schema-validated protobuf messages and read or mutate individual fields server-side. Start the server with `--protobuf` (or `EMBER_PROTOBUF=true`):

```bash
./bin/ember-server --protobuf
```

| Command | Description |
|---------|-------------|
| `PROTO.REGISTER name <descriptor>` | Register a compiled `FileDescriptorSet` |
| `PROTO.SET key type_name <data> [EX s] [PX ms] [NX\|XX]` | Store a validated protobuf value |
| `PROTO.GET key` | Retrieve the full encoded message |
| `PROTO.TYPE key` | Return the message type name |
| `PROTO.SCHEMAS` | List all registered schema names |
| `PROTO.DESCRIBE name` | List message types in a schema |
| `PROTO.GETFIELD key field_path` | Read a single field (dot-separated nested paths) |
| `PROTO.SETFIELD key field_path value` | Update a single scalar field |
| `PROTO.DELFIELD key field_path` | Clear a field to its default value |
| `PROTO.SCAN cursor [MATCH pattern] [COUNT n] [TYPE type_name]` | Cursor-scan protobuf keys, optionally filtered by message type |
| `PROTO.FIND cursor field_path value [MATCH pattern] [COUNT n] [TYPE type_name]` | Scan protobuf keys whose field matches `value` |

Field-level operations decode, mutate, and re-encode on the server, so clients do not need protobuf codegen for simple field reads and updates. Nested paths use dot notation (such as `address.city`); repeated, map, and nested message fields use `PROTO.GET`/`PROTO.SET` for full replacement.

## Vector similarity search

Ember includes a pure-Pith SIMD HNSW index (`std.math.simd` AVX-512F / AVX2+FMA / SSE2 / NEON) with real `F32`, `F16`, and `Q8` (`I8`) quantized storage, JSON metadata filtering, and parallel multi-shard search. It compiles into every binary with no extra build flags.

| Command | Description |
|---------|-------------|
| `VADD key element f32 [f32 ...] [METRIC COSINE\|L2\|IP] [QUANT F32\|F16\|Q8] [M n] [EF n] [SETATTR json]` | Add a vector and optional JSON attributes |
| `VADD_BATCH key DIM n [BINARY] elem1 vec1 elem2 vec2 ... [METRIC\|QUANT\|M\|EF]` | Add multiple vectors in one command |
| `VSETATTR key element json` | Set or clear (`""` / `"{}"`) JSON metadata attributes on a vector |
| `VGETATTR key element` | Retrieve raw JSON metadata attributes for a vector |
| `VSIM key f32 [f32 ...] COUNT k [EF n] [WITHSCORES] [FILTER expr]` | Find `k` nearest neighbors, optionally filtered on metadata |
| `VSIM_MULTI numkeys key... f32 [f32 ...] COUNT k [EF n] [WITHSCORES] [FILTER expr]` | Search multiple sharded vector keys in parallel across shards and merge global top-`k` |
| `VREM key element` | Remove a vector |
| `VGET key element` | Retrieve stored (or dequantized) vector values |
| `VCARD key` | Number of vectors in the set |
| `VDIM key` | Dimensionality of the vector set |
| `VINFO key` | Metadata: dim, count, metric, quantization, M, ef |

Index configuration (`METRIC`, `QUANT`, `M`, `EF`) is set on the first `VADD` and locked after that. Dimensionality is inferred from the first vector, and each key owns an independent HNSW index.

```bash
# store Q8-quantized embeddings with JSON metadata
VADD docs doc1 0.1 0.2 0.3 METRIC COSINE QUANT Q8 SETATTR '{"tenant":"acme","score":95}'
VADD docs doc2 0.9 0.1 0.0 SETATTR '{"tenant":"beta","score":40}'
VADD docs doc3 0.0 0.8 0.2 SETATTR '{"tenant":"acme","score":80}'

# hybrid filtered nearest-neighbor search
VSIM docs 0.1 0.3 0.2 COUNT 2 WITHSCORES FILTER '.tenant == "acme" and .score >= 50'
# => 1) "doc1" 2) "0.05" 3) "doc3" 4) "0.12"

# parallel search across partitioned vector keys
VSIM_MULTI 2 docs:part0 docs:part1 0.1 0.3 0.2 COUNT 10 WITHSCORES

VGETATTR docs doc1              # => "{\"tenant\":\"acme\",\"score\":95}"
VCARD docs                      # => (integer) 3
VDIM docs                       # => (integer) 3
VINFO docs                      # => metric, quantization, dim, count, M, ef
```

Distance metrics are `COSINE` (default), `L2` (squared Euclidean), and `IP` (inner product). Storage formats are `F32` (default, 4 bytes/dim), `F16` (IEEE-754 binary16, 2 bytes/dim), and `Q8` / `I8` (per-vector affine 8-bit quantization, 1 byte/dim). Filter expressions support `.field` / `field` paths (including nested objects), `==`, `!=`, `<`, `<=`, `>`, `>=`, `in [...]`, `not in [...]`, `and`/`&&`, `or`/`||`, `not`/`!`, and parentheses.

## Configuration

Ember is configured via environment variables (`EMBER_` prefix) and CLI flags, resolving from lowest to highest priority: built-in defaults, environment variables, and CLI flags.

```bash
# start with CLI flags
ember-server --host 0.0.0.0 --port 6379 --maxmemory 256M --eviction allkeys-lru

# configure with EMBER_* environment variables (used by Docker Compose & Helm)
EMBER_PORT=8888 EMBER_MAX_MEMORY=256M EMBER_EVICTION_POLICY=allkeys-lru ember-server
```

Runtime changes via `CONFIG SET` apply immediately in memory (`maxmemory`, `maxmemory-policy`, `slowlog-log-slower-than`, `slowlog-max-len`, `notify-keyspace-events`).

### Flags and environment variables

| Flag | Env var | Default | Description |
|------|---------|---------|-------------|
| `--host` / `-b` | `EMBER_HOST` | `127.0.0.1` | Address to bind to |
| `--port` / `-p` | `EMBER_PORT` | `6379` | Plaintext RESP port (`0` disables when `--tls-port` is set) |
| `--shards` / `-s` | `EMBER_SHARDS` | CPU cores | Number of independent shards |
| `--maxmemory` / `-m` | `EMBER_MAX_MEMORY` | `0` (unlimited) | Memory limit (e.g., `256M`, `1G`) |
| `--eviction` / `-e` | `EMBER_EVICTION_POLICY` | `noeviction` | `noeviction` or `allkeys-lru` |
| `--max-clients` / `-c` | `EMBER_MAX_CLIENTS` | `10000` | Maximum concurrent client connections |
| `--data-dir` | `EMBER_DATA_DIR` | none | Directory for persistence files |
| `--appendonly` | `EMBER_APPENDONLY` | `false` | Enable append-only file logging |
| `--appendfsync` | `EMBER_APPENDFSYNC` | `everysec` | Fsync policy: `always`, `everysec`, `no` |
| `--save-interval` | `EMBER_SAVE_INTERVAL` | `0` | Periodic background snapshot interval in seconds (`0` disables) |
| `--encryption-key-file` | `EMBER_ENCRYPTION_KEY_FILE` | none | Path to 32-byte (or 64-hex) key file for AES-256-GCM encryption at rest |
| `--metrics-port` | `EMBER_METRICS_PORT` | `0` | Prometheus `/metrics` and `/health` HTTP port (`0` disables) |
| `--slowlog-log-slower-than` | `EMBER_SLOWLOG_LOG_SLOWER_THAN` | `10000` | Log commands slower than N microseconds (`-1` disables) |
| `--slowlog-max-len` | `EMBER_SLOWLOG_MAX_LEN` | `128` | Max entries in slow log ring buffer |
| `--requirepass` | `EMBER_REQUIREPASS` | none | Require `AUTH` password (prefer `--requirepass-file` in production) |
| `--requirepass-file` | `EMBER_REQUIREPASS_FILE` | none | Read default user password from a file |
| `--aclfile` | `EMBER_ACLFILE` | none | ACL file loaded at startup (`user <name> <rules...>` lines) |
| `--protected-mode` | `EMBER_PROTECTED_MODE` | `yes` | Reject remote clients on public binds when the `default` user has no password |
| `--tls-port` | `EMBER_TLS_PORT` | `0` | Port for TLS RESP connections (must differ from `--grpc-port`) |
| `--tls-cert-file` | `EMBER_TLS_CERT_FILE` | none | Path to server certificate (PEM) |
| `--tls-key-file` | `EMBER_TLS_KEY_FILE` | none | Path to server private key (PEM) |
| `--tls-ca-cert-file` | `EMBER_TLS_CA_CERT_FILE` | none | Path to CA certificate for client verification |
| `--tls-auth-clients` | `EMBER_TLS_AUTH_CLIENTS` | `auto` | Require client certificates (`auto`, `yes`, or `no`; `auto` enables mTLS when CA cert is set) |
| `--grpc-port` | `EMBER_GRPC_PORT` | `0` | Native HTTP/2 gRPC listener port (e.g., `6380`; `0` disables) |
| `--protobuf` | `EMBER_PROTOBUF` | `false` | Enable `PROTO.*` commands |
| `--reuse-port` | `EMBER_REUSE_PORT` | `false` | Enable `SO_REUSEPORT` on the TCP listener |
| `--cluster-enabled` | `EMBER_CLUSTER_ENABLED` | `false` | Enable cluster mode with SWIM gossip and slot routing |
| `--cluster-bootstrap` | `EMBER_CLUSTER_BOOTSTRAP` | `false` | Bootstrap a single-node cluster owning all 16,384 slots |
| `--cluster-port-offset` | `EMBER_CLUSTER_PORT_OFFSET` | `10000` | Port offset for the cluster gossip bus (`port + offset`) |
| `--cluster-node-timeout` | `EMBER_CLUSTER_NODE_TIMEOUT` | `5000` | Node timeout in milliseconds for failure detection |
| `--cluster-auth-pass` | `EMBER_CLUSTER_AUTH_PASS` | none | HMAC-SHA256 cluster secret (required off loopback; prefer `--cluster-auth-pass-file`) |
| `--cluster-auth-pass-file` | `EMBER_CLUSTER_AUTH_PASS_FILE` | none | Read cluster secret from a `0600` file |
| `--cluster-announce-ip` | `EMBER_CLUSTER_ANNOUNCE_IP` | none | IP address advertised to cluster peers |
| `--repl-port` | `EMBER_REPL_PORT` | `0` | Standalone replication server TCP port (`0` = off unless cluster) |
| `--replicaof` | `EMBER_REPLICAOF` | none | Replicate from primary at `host:port` |
| `--healthcheck` | - | `false` | Probe local server with `PING` and exit `0` if healthy |
| `--version` / `-V` | - | - | Print version and exit |

## Build and development

```bash
make check          # fmt-check, typecheck, lint, doc-check, and PITH_QUARANTINE=1 tests
make build          # fast dev build (Cranelift) -> bin/ember-server, bin/ember-cli
make release        # optimized LLVM build -> bin/ember-server, bin/ember-cli
make test           # run all unit and integration tests under PITH_QUARANTINE=1
make bench-micro    # run hot-path RESP3 and keyspace microbenchmarks
make docker-build   # build docker image
make helm-lint      # validate helm chart
make helm-template  # render helm templates
```

See [CONTRIBUTING.md](CONTRIBUTING.md) for development workflow and code standards.

## Kubernetes

Deploy to Kubernetes with [Helm](https://helm.sh):

```bash
# add the helm repo
helm repo add ember https://charts.emberdb.com

# install with defaults (single replica, ClusterIP service)
helm install ember ember/ember

# install with custom settings
helm install ember ember/ember \
  --set ember.maxMemory=512M \
  --set ember.evictionPolicy=allkeys-lru \
  --set ember.appendonly=true \
  --set persistence.enabled=true

# connect via port-forward
kubectl port-forward svc/ember 6379:6379
ember-cli
```

See [helm/ember/values.yaml](helm/ember/values.yaml) for all configurable values.

## Project structure

```text
pith.toml             package manifest (root = "src/main.pith")
src/                  31 production modules (~30.0k LOC, 0 unsafe) + 9 integration test suites
  main.pith           ember-server CLI, env config, healthcheck, signal handling
  cli_main.pith       ember-cli (REPL, doctor, watch, cluster subcommands, benchmark)
  server.pith         TCP/TLS listener, connection loop, HELLO negotiation, pipeline batching
  engine.pith         sharded engine, {tag} FNV-1a routing, fan-out, parallel VSIM_MULTI
  keyspace.pith       sharded keyspace, parallel-deadline TTLs, GCRA RATELIMIT, WATCH versions
  slab.pith           direct-append ValueSlab inline arena (tcache pages, 63-bit handles)
  resp.pith           zero-copy RESP3/RESP2 parser and serializer
  command.pith        command decoder and command registry (228 top-level commands)
  grpc_server.pith    native HTTP/2 gRPC server (130 RPCs, bidirectional Pipeline)
  vector.pith         pure-Pith SIMD HNSW index (F32/F16/Q8 packed pages, filtered search)
  vector_filter.pith  JSON metadata attribute parser and flat-AST FILTER evaluator
  persistence.pith    per-shard AOF v6/v7, snapshots, atomic commits, recovery
  cluster.pith        16,384 CRC16 slots, SWIM gossip, epochs, failover, migration
  replication.pith    primary/replica streaming replication v5
  ...                 list_val, hash_val, set_val, zset, bitmap, hll, proto_store, acl, pubsub, ...
clients/
  ember-go/           Go gRPC client (130/130 RPCs, Pipeline, typed errors, DialPool)
  ember-py/           Python gRPC client (130/130 RPCs, Pipeline, typed errors, EmberPool)
  ember-ts/           TypeScript gRPC client (npm: emberdb; 130/130 RPCs, Pipeline, typed errors, EmberPool)
proto/                canonical ember.v1.EmberCache gRPC protobuf definitions
helm/                 Kubernetes Helm chart
bench/                head-to-head benchmark scripts and regression harness
scripts/              test runner, dev-cluster helper, proto drift check, installer
```

## Benchmarks

Tested sequentially on a quiet AMD Ryzen 9 9950X (16 cores / 32 threads, Linux 7.3.8) against Redis 7.4.12, Dragonfly 2.2.1 (`io_uring`), ChromaDB, pgvector (PostgreSQL 18), and Qdrant 1.20.4. See [bench/README.md](bench/README.md) for full tables, methodology, and microbenchmarks.

| 64B, P=16 | vs Redis 7.4.12 | vs Dragonfly 2.2.1 (`io_uring`) |
|-----------|----------------:|--------------------------------:|
| SET (`memtier_benchmark`, 48c, 5s) | **2.39x faster** (`6.09M` vs `2.55M`, `0.26ms` vs `0.44ms` p99) | **1.75x faster** (`6.09M` vs `3.48M`, `0.26ms` vs `0.56ms` p99) |
| GET (`memtier_benchmark`, 48c, 5s) | **2.62x faster** (`7.14M` vs `2.72M`, `0.20ms` vs `0.45ms` p99) | **2.14x faster** (`7.14M` vs `3.33M`, `0.20ms` vs `1.06ms` p99) |
| SET / GET (`ember-cli`, 50c, 16 shards) | **3.23x / 5.60x faster** (`6.70M / 12.89M`) | **1.24x / 2.18x faster** (`5.40M / 5.90M`) |

Ember is narrower than Redis and Dragonfly, which have years of production history and broader command sets (Lua scripting, Streams, Geo, and modules). Dragonfly's Dashtable also uses less RAM per item for strings, hashes, and sorted sets (`48` to `64 B` vs Ember's `76` to `134 B`) and leads `1KB` SET and deep-pipeline 16-shard `P=64`/`P=256` SET on `ember-cli`. Ember uses less RAM than Redis across all four measured data types, beats Dragonfly by 3.1x on 5-member set RAM, and leads both Redis and Dragonfly across all 8 `memtier_benchmark` workloads and all 7 `ember-cli` data types. See [bench/README.md](bench/README.md) for the complete breakdown.

Highlights from the quiet-host benchmark suite:

- **Throughput and latency:** Leads both Redis and Dragonfly across all 8 steady-state `memtier_benchmark` workloads (`6.09M` SET/s, `7.14M` GET/s, `7.12M` mixed 1:10/s at P=16 with `0.20ms` to `0.26ms` p99; `927k` SET/s and `921k` GET/s at P=1 with `0.10ms` p99). With direct-append `ValueSlab` and packed `ZBlock`, `ember-cli benchmark` (16 shards, 64B, P=16) reaches `12.89M` GET/s, `6.70M` SET/s, `10.14M` HGET/s, `6.75M` HSET/s, `9.76M` SADD/s, `8.87M` ZADD/s, and `5.09M` LPUSH/s (`1.12M` SET/s and `1.50M` GET/s at P=1), scaling to `8.33M` SET/s and `16.22M` GET/s at 64 shards (`11.24M` SET / `32.42M` GET at P=256).
- **Memory:** Direct-append `ValueSlab` and packed sorted sets cut RAM by 48% to 69%: `134 B INFO / 140 B RSS` for 64B strings (`137 B` under `allkeys-lru`), `110 B INFO / 116 B RSS` for 5-field hashes, `85 B INFO / 86 B RSS` for 5-member sets, and `76 B INFO / 81 B RSS` for 100k-member sorted sets, using less RAM than Redis 7.4.12 (`147 / 131 / 102 / 105 B` RSS) on every tested type and 3.08x less than Dragonfly on 5-member sets (`265 B` RSS).
- **Persistence and encryption:** Reaches `5.45M` SET/s with plaintext AOF `everysec` and `4.50M` SET/s with AES-256-GCM encrypted AOF on NVMe (`4.14x` Redis plaintext AOF's `1.09M` SET/s).
- **Vector similarity (100k x 128-dim, cosine, k=10, M=16, ef=64):** Single-key `F32` reaches `2,081` qps (`0.59ms` p99) in `121.6 MiB` RSS (`1,650` qps / `0.85ms` p99 over gRPC), `F16` reaches `1,916` qps (`0.70ms` p99) in `97.7 MiB`, and `Q8` reaches `2,805` qps (`0.47ms` p99) in `84.5 MiB` RSS, ahead of pgvector (`2,000` qps, `193 MB`), ChromaDB (`1,291` qps, `159 MB`), and Qdrant (`671` qps, `1,107 MB`). Sharded across 16 partitions, parallel bulk insert reaches `45,540` vec/s (`F32`) and `33,751` vec/s (`Q8`), and `VSIM_MULTI` reaches `1,145` qps (`1.26ms` p99, `5.8x` faster than sequential `VSIM`).

```bash
./bench/bench-quick.sh       # quick sanity check
./bench/compare-redis.sh     # redis-benchmark comparison
./bench/bench-memtier.sh     # memtier_benchmark comparison
./bench/bench-vector.sh      # vector similarity (ember vs chromadb vs pgvector vs qdrant)
./bench/bench-grpc.sh        # gRPC vs RESP3
./bench/bench-all.sh         # run everything
```

## Architecture

Ember runs a sharded architecture over Pith's M:N green-task runtime. Each shard owns an independent partition of the keyspace protected by a compile-time verified `guard` mutex with no cross-shard locking on single-key hot paths.

In cluster mode (`--cluster-enabled`), multiple Ember nodes partition the keyspace across 16,384 CRC16 hash slots. SWIM gossip propagates membership, health, and slot ownership, config epochs resolve conflicting slot claims, and `MOVED`/`ASK` redirects route clients during normal operation and live slot migration.

Contributions are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md).

## Documentation

| Guide | Description |
|-------|-------------|
| [Redis compatibility](docs/compatibility.md) | Command-by-command support matrix |
| [Migrating from Redis](docs/migration-from-redis.md) | Config mapping, behavioral differences, and cutover steps |
| [Performance tuning](docs/performance-tuning.md) | Shard count, pipeline depth, and memory tuning |
| [Production checklist](docs/production-checklist.md) | OS tuning, memory limits, persistence, monitoring, and security |
| [Troubleshooting](docs/troubleshooting.md) | Common issues and fixes |
| [Client libraries](docs/clients.md) | Official gRPC SDKs plus Redis clients (`ioredis`, `go-redis`, `redis-py`, etc.) |
| [Architecture](ARCHITECTURE.md) | Execution model, protocol layer, data model, persistence, and clustering |
| [Changelog](CHANGELOG.md) | Release history and rewrite summary |
| [Security policy](SECURITY.md) | Vulnerability reporting, memory safety, and deployment hardening |

## Security

See [SECURITY.md](SECURITY.md) for vulnerability reporting, memory-safety guarantees, deployment hardening, and encryption key management. Configure authentication with `--requirepass-file` or `--aclfile` before exposing Ember beyond loopback; protected mode rejects remote connections on public binds when the `default` user has no password.

**Important:** If you enable encryption at rest, back up your `--encryption-key-file` separately from `--data-dir`. Losing the key means losing the data.

## License

Apache 2.0
