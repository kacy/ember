<p align="center">
  <img src="ember-logo.png" alt="ember logo" width="200">
</p>

<p align="center">
  <a href="https://github.com/kacy/ember/actions"><img src="https://github.com/kacy/ember/workflows/ci/badge.svg" alt="build status"></a>
  <a href="https://crates.io/crates/ember-server"><img src="https://img.shields.io/crates/v/ember-server.svg" alt="crates.io"></a>
  <img src="https://img.shields.io/badge/rust-1.93%2B-blue.svg" alt="rust version">
  <a href="https://github.com/kacy/ember/blob/main/LICENSE"><img src="https://img.shields.io/badge/license-Apache%202.0-blue.svg" alt="license"></a>
  <a href="https://charts.emberdb.com"><img src="https://img.shields.io/badge/helm-charts.emberdb.com-0f1689.svg" alt="helm chart"></a>
  <a href="https://github.com/kacy/homebrew-ember"><img src="https://img.shields.io/badge/homebrew-kacy%2Fember-f9a825.svg" alt="homebrew"></a>
</p>

# ember

a low-latency, memory-efficient, distributed cache written in Rust. ember speaks RESP3, works with `redis-cli` and existing Redis client libraries, and also ships optional gRPC, vector search, protobuf storage, and encryption-at-rest features.

## overview

### data types and commands

- strings: `GET`, `SET` (`NX`/`XX`/`EX`/`PX`), `MGET`, `MSET`, `MSETNX`, `INCR`/`DECR`, `INCRBY`/`DECRBY`, `INCRBYFLOAT`, `APPEND`, `STRLEN`, `GETRANGE`/`SUBSTR`, `SETRANGE`, `GETSET`, `GETDEL`, `GETEX`
- lists: `LPUSH`, `LPUSHX`, `RPUSH`, `RPUSHX`, `LPOP`, `RPOP`, `LRANGE`, `LLEN`, `LINDEX`, `LSET`, `LTRIM`, `LINSERT`, `LREM`, `LPOS`, `LMOVE`, `LMPOP`, `BLPOP`, `BRPOP`
- sorted sets: `ZADD` (`NX`/`XX`/`GT`/`LT`/`CH`), `ZREM`, `ZSCORE`, `ZMSCORE`, `ZRANK`, `ZREVRANK`, `ZRANGE`, `ZREVRANGE`, `ZRANGEBYSCORE`, `ZREVRANGEBYSCORE`, `ZRANGEBYLEX`, `ZLEXCOUNT`, `ZINCRBY`, `ZCOUNT`, `ZPOPMIN`, `ZPOPMAX`, `BZPOPMIN`, `BZPOPMAX`, `ZCARD`, `ZSCAN`, `ZUNION`, `ZINTER`, `ZDIFF`, `ZUNIONSTORE`, `ZINTERSTORE`, `ZDIFFSTORE`, `ZMPOP`, `ZRANDMEMBER`
- hashes: `HSET`, `HMSET`, `HGET`, `HGETALL`, `HDEL`, `HEXISTS`, `HLEN`, `HINCRBY`, `HINCRBYFLOAT`, `HKEYS`, `HVALS`, `HMGET`, `HSCAN`, `HRANDFIELD`
- sets: `SADD`, `SREM`, `SMEMBERS`, `SISMEMBER`, `SCARD`, `SMISMEMBER`, `SUNION`, `SINTER`, `SDIFF`, `SUNIONSTORE`, `SINTERSTORE`, `SDIFFSTORE`, `SRANDMEMBER`, `SPOP`, `SSCAN`, `SMOVE`, `SINTERCARD`
- bitmaps: `GETBIT`, `SETBIT`, `BITCOUNT`, `BITPOS`, `BITOP`
- keys and lifecycle: `DEL`, `UNLINK`, `EXISTS`, `EXPIRE`, `EXPIREAT`, `EXPIRETIME`, `TTL`, `PEXPIRE`, `PEXPIREAT`, `PEXPIRETIME`, `PTTL`, `PERSIST`, `TYPE`, `SCAN`, `KEYS`, `RENAME`, `RENAMENX`, `COPY`, `TOUCH`, `RANDOMKEY`, `SORT`, `OBJECT ENCODING`/`REFCOUNT`, `WAIT`
- transactions and pub/sub: `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH`, `SUBSCRIBE`, `UNSUBSCRIBE`, `PSUBSCRIBE`, `PUNSUBSCRIBE`, `PUBLISH`, `PUBSUB`
- server and ACLs: `PING`, `ECHO`, `INFO` (7 sections), `DBSIZE`, `FLUSHDB`, `FLUSHALL`, `MEMORY USAGE`, `BGSAVE`, `BGREWRITEAOF`, `AUTH`, `QUIT`, `CONFIG GET`/`SET`/`REWRITE`, `SLOWLOG`, `CLIENT ID`/`SETNAME`/`GETNAME`/`LIST`/`KILL`, `TIME`, `LASTSAVE`, `ROLE`, `MONITOR`, `COMMAND`, and `ACL` (`SETUSER`, `GETUSER`, `DELUSER`, `LIST`, `WHOAMI`, `CAT`, `USERS`, `LOG`, `SAVE`, `LOAD`)

### engine, durability, and security

ember uses a shared-nothing, thread-per-core engine with pipelined batch dispatch, lazy and active key expiration, per-shard memory tracking with approximate `allkeys-lru` eviction, and two-phase graceful shutdown draining on `SIGINT`/`SIGTERM`.

persistence writes per-shard append-only logs (AOF) and non-blocking forkless point-in-time snapshots (`BGSAVE`, `BGREWRITEAOF`, and `--save-interval`) with background disk/crypto I/O and AOF delta replay, parallel recovery on startup, and optional AES-256-GCM encryption at rest (`--features encryption`) with offline key rotation (`--rotate-key`).

for production deployments, ember includes cluster mode (16,384 hash slots, SWIM gossip, epoch-based failover, live slot migration), `--requirepass` and `--aclfile` authentication, protected mode for public binds, TLS and mTLS (`--tls-port`), Prometheus `/metrics` and `/health` (`--metrics-port`), `ember-client` (async RESP3 Rust client with `Pool` connection pooling), and `ember-cli` (REPL with `COMMAND_TABLE`-driven autocomplete and hints, `doctor` health check, cluster subcommands, and a built-in benchmark tool).

optional compile-time features add HNSW vector similarity search (`--features vector`), schema-validated protobuf storage (`--features protobuf`), and a typed gRPC API (`--features grpc`) with Go, Python, and TypeScript clients covering all 130 RPCs and bidirectional streaming `Pipeline`.

## quickest start

```bash
# docker, no install needed
docker run -p 6379:6379 ghcr.io/kacy/ember:latest
redis-cli ping
# => PONG
```

or use docker compose for a persistent single-node setup:

```bash
curl -O https://raw.githubusercontent.com/kacy/ember/main/docker-compose.yml
docker compose up -d
redis-cli ping
```

## not supported

some Redis features are intentionally excluded:

- lua scripting (`EVAL`, `EVALSHA`, `SCRIPT *`, `FCALL`, `FUNCTION *`) is not implemented and not planned.
- streams (`XADD`, `XREAD`, etc.) are not implemented; use a dedicated stream store such as Kafka or Redpanda.
- multiple databases (`SELECT`, `MOVE`, `SWAPDB`) are not supported; ember is single-database by design.
- `BITFIELD` and `BITFIELD_RO` are not planned.

see [docs/compatibility.md](docs/compatibility.md) for the full command support matrix.

## notable differences from redis

- `RENAME`, `RENAMENX`, and `COPY` require source and destination keys to hash to the same shard. use `{tag}` hash tags to co-locate related keys.
- transactions (`MULTI`/`EXEC`) are atomic within a single shard. cross-shard transactions execute in order without global rollback, matching Redis Cluster.
- geo commands (`GEOADD`, `GEOSEARCH`, etc.) are not implemented yet.
- `redis-cli` connects on port `6379` (RESP3). when compiled with `--features grpc`, the typed gRPC API listens on port `6380` by default (switching to TLS automatically when `tls-port` is configured).

## install

**homebrew (macOS/Linux)**

```bash
brew tap kacy/ember
brew install ember-db
```

this installs both `ember-server` and `ember-cli`.

**install script**

```bash
curl -fsSL https://emberdb.com/install | bash
```

installs the latest `ember-server` and `ember-cli` to `/usr/local/bin`. optional flags:

```bash
# server only (skip ember-cli)
curl -fsSL https://emberdb.com/install | bash -s -- --server-only

# pin to a specific version
curl -fsSL https://emberdb.com/install | bash -s -- --version v0.4.10

# custom install directory
curl -fsSL https://emberdb.com/install | bash -s -- --prefix ~/.local/bin
```

**from source**

```bash
git clone https://github.com/kacy/ember
cd ember
cargo build --release
```

## quickstart

```bash
# build server and cli
cargo build --release

# run the server (defaults to 127.0.0.1:6379)
./target/release/ember-server

# with memory limit and eviction
./target/release/ember-server --max-memory 256M --eviction-policy allkeys-lru

# with persistence
./target/release/ember-server --data-dir ./data --appendonly

# with encryption at rest (requires --features encryption)
./target/release/ember-server --data-dir ./data --appendonly \
  --encryption-key-file /path/to/keyfile

# with TLS alongside plain TCP (use a port other than 6380 if built with --features grpc)
./target/release/ember-server --tls-port 6381 \
  --tls-cert-file cert.pem --tls-key-file key.pem
```

ember speaks RESP3, so `redis-cli` works directly, while `ember-cli` adds syntax highlighting, tab completion, inline hints, and auto-reconnect.

```bash
# ember-cli: interactive REPL with autocomplete and help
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

SADD tags rust cache fast       # => (integer) 3
SMEMBERS tags                   # => 1) "cache" 2) "fast" 3) "rust"

SET temp data EX 60
TTL temp                        # => 59

SCAN 0 MATCH "user:*" COUNT 100
DBSIZE                          # => (integer) 6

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

## clustering

ember distributes keys across 16,384 hash slots using CRC16. each primary owns a non-overlapping set of slots. SWIM gossip propagates membership, health, and slot ownership, config epochs settle conflicting slot claims, and `MOVED`/`ASK` redirects keep clients routed to the right node during normal traffic and live slot migration.

### quickstart

the fastest way to run a 3-node cluster locally:

```bash
make cluster
```

this builds the release binaries if needed, starts three nodes on ports `6379`, `6380`, and `6381`, joins them, and divides all 16,384 hash slots evenly.

to start a 3-node cluster manually (using ports `7001` through `7003` so nothing collides with the default gRPC port `6380` if `--features grpc` is enabled):

```bash
# start three cluster nodes without --cluster-bootstrap so slots stay unassigned
./target/release/ember-server --port 7001 --cluster-enabled --data-dir ./data/node-a
./target/release/ember-server --port 7002 --cluster-enabled --data-dir ./data/node-b
./target/release/ember-server --port 7003 --cluster-enabled --data-dir ./data/node-c

# join nodes B and C into A
ember-cli -p 7002 cluster meet 127.0.0.1 7001
ember-cli -p 7003 cluster meet 127.0.0.1 7001

# assign non-overlapping slot ranges across all three nodes
ember-cli -p 7001 cluster addslotsrange 0 5460
ember-cli -p 7002 cluster addslotsrange 5461 10922
ember-cli -p 7003 cluster addslotsrange 10923 16383
```

you can also replace the `meet` and `addslotsrange` steps with a single `ember-cli cluster create 127.0.0.1:7001 127.0.0.1:7002 127.0.0.1:7003` call. (`--cluster-bootstrap` is for spinning up a single-node cluster owning all 16,384 slots immediately.)

verify the cluster:

```bash
ember-cli -p 7001 cluster info      # cluster_state:ok, cluster_slots_assigned:16384
ember-cli -p 7002 cluster nodes     # 3 nodes, each with its slot range
```

clients that support Redis Cluster mode (including `redis-cli --cluster`) follow `MOVED` and `ASK` redirects automatically.

stop the dev cluster and clean up:

```bash
make cluster-stop   # SIGTERM the nodes, keep data
make cluster-clean  # stop + delete ./data/cluster/
```

### cluster commands

| command | description |
|---------|-------------|
| `CLUSTER INFO` | cluster state, slot counts, node count |
| `CLUSTER NODES` | list all known nodes with their slot ranges |
| `CLUSTER SLOTS` | slot-to-node mapping in array form |
| `CLUSTER KEYSLOT key` | return the hash slot for a key |
| `CLUSTER MYID` | return this node's ID |
| `CLUSTER MEET host port` | join another node into the cluster |
| `CLUSTER ADDSLOTS slot [slot ...]` | assign slots to this node |
| `CLUSTER ADDSLOTSRANGE start end` | assign a contiguous slot range to this node |
| `CLUSTER DELSLOTS slot [slot ...]` | remove slot assignments from this node |
| `CLUSTER FORGET node-id` | remove a node from the cluster view |
| `CLUSTER REPLICATE node-id` | configure this node as a replica of a primary |
| `CLUSTER REPLICAS node-id` | list replicas replicating a primary |
| `CLUSTER FAILOVER [FORCE\|TAKEOVER]` | promote a replica to primary |
| `CLUSTER SETSLOT slot IMPORTING\|MIGRATING\|NODE\|STABLE ...` | manage slot migration state |
| `CLUSTER COUNTKEYSINSLOT slot` | count keys owned by a slot on this node |
| `CLUSTER GETKEYSINSLOT slot count` | list keys in a slot (used during migration) |
| `MIGRATE host port key db timeout [COPY] [REPLACE] [AUTH pw \| AUTH2 user pw]` | move a key to another cluster node |
| `RESTORE key ttl payload` | receive a migrated key |
| `ASKING` | tell the server to honor an ASK redirect for the next command |

see [ARCHITECTURE.md](ARCHITECTURE.md) for how clustering works under the hood (gossip, config epochs, hash slots, replication, and migration).

## protobuf storage

ember can store schema-validated protobuf messages and read or mutate individual fields server-side. compile with `--features protobuf` and start the server with `--protobuf` (or `protobuf = true` in `ember.toml`):

```bash
cargo build --release --features protobuf
./target/release/ember-server --protobuf
```

| command | description |
|---------|-------------|
| `PROTO.REGISTER name <descriptor>` | register a compiled FileDescriptorSet |
| `PROTO.SET key type_name <data> [EX s] [PX ms] [NX\|XX]` | store a validated protobuf value |
| `PROTO.GET key` | retrieve the full encoded message |
| `PROTO.TYPE key` | return the message type name |
| `PROTO.SCHEMAS` | list all registered schema names |
| `PROTO.DESCRIBE name` | list message types in a schema |
| `PROTO.GETFIELD key field_path` | read a single field (dot-separated nested paths) |
| `PROTO.SETFIELD key field_path value` | update a single scalar field |
| `PROTO.DELFIELD key field_path` | clear a field to its default value |
| `PROTO.SCAN cursor [MATCH pattern] [COUNT n] [TYPE type_name]` | cursor-scan protobuf keys, optionally filtered by message type |
| `PROTO.FIND cursor field_path value [MATCH pattern] [COUNT n] [TYPE type_name]` | scan protobuf keys whose field matches `value` |

field-level operations decode, mutate, and re-encode on the server, so clients do not need protobuf codegen for simple field reads and updates. nested paths use dot notation (such as `address.city`); repeated, map, and nested message fields use `PROTO.GET`/`PROTO.SET` for full replacement.

## vector similarity search

ember supports HNSW-backed approximate nearest neighbor search for recommendation systems, semantic search, and RAG pipelines. compile with `--features vector` to enable:

```bash
cargo build --release --features vector
```

| command | description |
|---------|-------------|
| `VADD key element f32 [f32 ...] [METRIC COSINE\|L2\|IP] [QUANT F32\|F16\|Q8] [M n] [EF n]` | add a vector to the set |
| `VADD_BATCH key DIM n elem1 f32... elem2 f32... [METRIC\|QUANT\|M\|EF]` | add multiple vectors in one command |
| `VSIM key f32 [f32 ...] COUNT k [EF n] [WITHSCORES]` | k nearest neighbors |
| `VREM key element` | remove a vector |
| `VGET key element` | retrieve stored vector values |
| `VCARD key` | number of vectors in the set |
| `VDIM key` | dimensionality of the vector set |
| `VINFO key` | metadata: dim, count, metric, quantization, M, ef |

index configuration (`METRIC`, `QUANT`, `M`, `EF`) is set on the first `VADD` and locked after that. dimensionality is inferred from the first vector, and each key owns an independent HNSW index.

```bash
# store embeddings
VADD docs doc1 0.1 0.2 0.3 METRIC COSINE
VADD docs doc2 0.9 0.1 0.0
VADD docs doc3 0.0 0.8 0.2

# find 2 nearest neighbors
VSIM docs 0.1 0.3 0.2 COUNT 2 WITHSCORES
# => 1) "doc1" 2) "0.05" 3) "doc3" 4) "0.12"

VCARD docs                      # => (integer) 3
VDIM docs                       # => (integer) 3
VINFO docs                      # => metric, quantization, dim, count, M, ef
```

distance metrics: `COSINE` (default), `L2` (squared euclidean), and `IP` (inner product). quantization modes: `F32` (default), `F16` (half precision), and `Q8` (8-bit integer).

## configuration

ember supports a TOML config file, environment variables (`EMBER_` prefix), and CLI flags. resolution order from lowest to highest priority: defaults -> config file -> env vars -> CLI flags.

```bash
# generate a config file with all defaults
ember-server --config-template > ember.toml

# start with a config file
ember-server --config ember.toml

# config file + CLI override
ember-server --config ember.toml --port 7777

# env vars use the EMBER_ prefix
EMBER_PORT=8888 ember-server --config ember.toml
```

see [`ember.example.toml`](ember.example.toml) for the full annotated config with all available options.

runtime changes via `CONFIG SET` persist in memory; `CONFIG REWRITE` writes them back into the config file while preserving other settings.

### common flags

| flag | default | description |
|------|---------|-------------|
| `--config` / `-c` | none | path to TOML config file |
| `--config-template` | none | print default config to stdout and exit |
| `--host` | `127.0.0.1` | address to bind to |
| `--port` | `6379` | plaintext RESP port (`0` disables when `--tls-port` is set) |
| `--shards` | CPU cores | number of worker threads (shards) |
| `--max-memory` | unlimited | memory limit (e.g., `256M`, `1G`) |
| `--eviction-policy` | `noeviction` | `noeviction` or `allkeys-lru` |
| `--data-dir` | none | directory for persistence files |
| `--appendonly` | `false` | enable append-only file logging |
| `--appendfsync` | `everysec` | fsync policy: `always`, `everysec`, `no` |
| `--save-interval` | `0` | periodic background snapshot interval in seconds (`0` disables) |
| `--metrics-port` | `0` | prometheus `/metrics` and `/health` HTTP port (`0` disables) |
| `--slowlog-log-slower-than` | `10000` | log commands slower than N microseconds (`-1` disables) |
| `--slowlog-max-len` | `128` | max entries in slow log ring buffer |
| `--requirepass` | none | require AUTH password (prefer `--requirepass-file` in production) |
| `--aclfile` | none | ACL file loaded at startup (`user <name> <rules...>` lines) |
| `--protected-mode` | `yes` | reject remote clients on public binds when default user has no password |
| `--tls-port` | `0` | port for TLS RESP connections (must differ from `--grpc-port`) |
| `--tls-cert-file` | none | path to server certificate (PEM) |
| `--tls-key-file` | none | path to server private key (PEM) |
| `--tls-ca-cert-file` | none | path to CA certificate for client verification |
| `--tls-auth-clients` | `auto` | require client certificates (`auto`, `yes`, or `no`; `auto` enables mTLS when CA cert is set) |
| `--encryption-key-file` | none | path to 32-byte key file for AES-256-GCM encryption at rest (`--features encryption`) |
| `--rotate-key` | `false` | rotate at-rest encryption keys offline for `--data-dir` and exit (`--features encryption`) |
| `--new-encryption-key-file` | none | path to new 32-byte key file used with `--rotate-key` (`--features encryption`) |
| `--protobuf` | `false` | enable `PROTO.*` commands (`--features protobuf`) |
| `--grpc-port` | `6380` | gRPC listener port (`--features grpc`; `0` or `--no-grpc` disables) |
| `--cluster-enabled` | `false` | enable cluster mode with gossip discovery and slot routing |
| `--cluster-bootstrap` | `false` | bootstrap a single-node cluster owning all 16,384 slots |
| `--cluster-port-offset` | `10000` | port offset for the cluster gossip bus (`port + offset`) |
| `--cluster-node-timeout` | `5000` | node timeout in milliseconds for failure detection |
| `--cluster-auth-pass` | none | HMAC-SHA256 cluster secret (required off loopback; prefer `--cluster-auth-pass-file`) |

## build & development

```bash
make check          # fmt-check, clippy, tests
make build          # debug build
make release        # release build
make test           # run workspace tests
make docker-build   # build docker image
make helm-lint      # validate helm chart
make helm-template  # render helm templates
```

see [CONTRIBUTING.md](CONTRIBUTING.md) for development workflow and code standards.

## kubernetes

deploy to kubernetes with [Helm](https://helm.sh):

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

see [helm/ember/values.yaml](helm/ember/values.yaml) for all configurable values.

## project structure

```text
crates/
  ember-server/       main server binary
  ember-core/         core engine (keyspace, types, sharding)
  ember-protocol/     RESP3 wire protocol
  ember-persistence/  AOF and snapshot durability
  ember-cluster/      gossip, failover, slot management, migration
  ember-client/       async RESP3 client library with connection pooling (`Pool`)
  ember-cli/          interactive CLI client (REPL, doctor, cluster subcommands, benchmark)
clients/
  ember-go/           Go gRPC client (130/130 RPCs + streaming Pipeline)
  ember-py/           Python gRPC client (130/130 RPCs + streaming Pipeline)
  ember-ts/           TypeScript gRPC client (npm: emberdb; 130/130 RPCs + streaming Pipeline)
fuzz/                 cargo-fuzz targets for RESP, AOF, snapshot, and gossip codecs
```

## benchmarks

tested locally head-to-head on an AMD Ryzen 9 9950X (16 cores / 32 threads, Linux 7.3) against Redis 7.4.12, Dragonfly 2.2.1 (`io_uring`), ChromaDB, pgvector (PostgreSQL 18), and Qdrant v1.20.4. see [bench/README.md](bench/README.md) for full tables, methodology, and Criterion micro-benchmarks.

| 64B, P=16 | vs redis 7.4 | vs dragonfly 2.2 (`io_uring`) |
|-----------|-------------:|------------------------------:|
| **SET** (`memtier_benchmark`, 48c, 5s) | **1.47x faster** (`3.86M` vs `2.63M`) | **1.10x faster** (`3.86M` vs `3.51M`) |
| **GET** (`memtier_benchmark`, 48c, 5s) | **1.35x faster** (`4.14M` vs `3.07M`) | **1.07x faster** (`4.14M` vs `3.87M`) |
| **SET / GET** (`ember-cli`, 50c, 32 shards) | **2.1x / 2.0x faster** (`4.72M / 4.97M`) | **1.11x / 1.02x** (`4.26M / 4.88M`) |

take these comparisons with a grain of salt: ember is a small indie project, whereas Redis and Dragonfly are mature systems built by large teams over many years (and Dragonfly pulls ahead at extreme pipeline depths P>=64). see [bench/README.md](bench/README.md) for full caveats.

key results:

- throughput and latency: leads both Redis and Dragonfly on all 8 steady-state `memtier_benchmark` workloads (`3.86M` SET/s, `4.14M` GET/s, `4.09M` mixed 1:10/s at P=16 with `0.45-0.48ms` p99; `689k-696k` ops/s at P=1). peaks at `6.96M` SET/s and `6.73M` GET/s (`11µs` p99) with `--shards 8` on `ember-cli benchmark`.
- data types and transactions: `4.10M-4.70M` ops/s across `LPUSH`, `SADD`, `ZADD`, `HSET`, and `HGET` at P=16 (2.4x to 6.4x Redis); `864k` `MULTI/SET/EXEC`/s at P=1 (6.4% overhead, 2.2x Redis).
- persistence and encryption: `4.58M` SET/s with plaintext AOF `everysec` (-2.9%) and `4.42M` SET/s with AES-256-GCM encrypted AOF (-3.5% vs plaintext AOF, 0% GET overhead, 3.7x Redis plaintext AOF).
- vector similarity (100k x 128-dim, cosine, k=10, M=16, ef=64): `4,066` queries/sec (`0.345ms` p99, gRPC) and `3,434` qps (RESP), which is 2.1x pgvector, 3.2x ChromaDB, and 6.1x Qdrant, in 111-112 MB loaded RSS (roughly 10x less than Qdrant's 1.11 GB).
- memory: `200 B/key` strings, `235 B/key` 5-field hashes, `115 B/member` sorted sets (Redis: `157 / 147 / 97 B`).

```bash
./bench/bench-quick.sh       # quick sanity check
./bench/compare-redis.sh     # redis-benchmark comparison
./bench/bench-memtier.sh     # memtier_benchmark comparison
./bench/bench-vector.sh      # vector similarity (ember vs chromadb vs pgvector vs qdrant)
./bench/bench-grpc.sh        # gRPC vs RESP3
./bench/bench-all.sh         # run everything
```

180 top-level commands (220 with subcommands), 2,271 workspace tests. see [bench/README.md](bench/README.md) for full methodology and results.

## architecture

ember uses a thread-per-core architecture with channel-based routing. each shard owns a partition of the keyspace with no cross-shard locking on the hot path.

in cluster mode (`--cluster-enabled`), multiple ember nodes partition the keyspace across 16,384 CRC16 hash slots. SWIM gossip propagates membership, health, and slot ownership, config epochs resolve conflicting slot claims, and `MOVED`/`ASK` redirects route clients during normal operation and live slot migration.

contributions are welcome. see [CONTRIBUTING.md](CONTRIBUTING.md).

## documentation

| guide | description |
|-------|-------------|
| [redis compatibility](docs/compatibility.md) | command-by-command support matrix |
| [migrating from redis](docs/migration-from-redis.md) | config mapping, behavioral differences, step-by-step migration |
| [performance tuning](docs/performance-tuning.md) | shard count, pipeline depth, memory tuning |
| [production checklist](docs/production-checklist.md) | OS tuning, memory limits, persistence, monitoring, security |
| [troubleshooting](docs/troubleshooting.md) | common issues and solutions |
| [client libraries](docs/clients.md) | official gRPC/Rust SDKs and Redis clients (ioredis, go-redis, redis-py, etc.) |
| [architecture deep dive](ARCHITECTURE.md) | execution model, protocol layer, data model, persistence, clustering |
| [changelog](CHANGELOG.md) | release history and phase summaries |
| [security policy](SECURITY.md) | vulnerability reporting, deployment hardening |

## security

see [SECURITY.md](SECURITY.md) for vulnerability reporting, deployment hardening, and encryption key management. use `--requirepass` or `--aclfile` for authentication. protected mode is active by default when the `default` user has no password on public binds, rejecting remote connections. for encryption at rest, back up your `--encryption-key-file` separately from your data directory; key loss means data loss. live key rotation is not supported; stop the server and run `--rotate-key` to re-encrypt a data directory under a new key.

## license

Apache 2.0
