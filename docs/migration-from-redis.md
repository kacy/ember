# Migrating from Redis to Ember

Ember speaks RESP3 on port `6379` by default, so most existing Redis client libraries connect without code changes. This guide covers command differences to audit, config mapping from `redis.conf` to `ember.toml`, behavioral differences, and a step-by-step cutover plan.

## Table of contents

1. [Command compatibility](#command-compatibility)
2. [Configuration mapping](#configuration-mapping)
3. [Behavioral differences](#behavioral-differences)
4. [Migration steps](#migration-steps)

## Command compatibility

Ember registers 183 top-level commands in `COMMAND_TABLE` (164 Redis commands plus 8 optional vector `V*` commands and 11 optional protobuf `PROTO.*` commands; 223 distinct commands and subcommands). See [compatibility.md](compatibility.md) for the complete command support matrix.

Before migrating, audit your application against the main gaps and differences:

- Unsupported commands: Lua scripting (`EVAL`, `EVALSHA`, `SCRIPT *`, `FCALL`, `FUNCTION *`), Streams (`XADD`, `XREAD`, and related commands), multiple databases (`SELECT`, `MOVE`, `SWAPDB`), `BITFIELD`/`BITFIELD_RO`, Geo commands (`GEOADD`, `GEOSEARCH`, etc., not implemented yet), `SAVE` (use `BGSAVE`), and `SHUTDOWN` (send `SIGTERM`).
- Same-shard requirement: `RENAME`, `RENAMENX`, and `COPY` require both keys to hash to the same shard. Use `{tag}` hash tags to co-locate keys you plan to rename or copy.
- Transactions: `MULTI`/`EXEC` is atomic within a single shard; cross-shard transactions run in order without global rollback, matching Redis Cluster.
- HyperLogLog type: `PFADD`, `PFCOUNT`, and `PFMERGE` work across single-shard and multi-shard keys, though `TYPE` returns `hyperloglog` instead of `string`, so string commands like `GET` return `WRONGTYPE` on HyperLogLog keys.
- Supported parity and legacy commands: `HMSET`, `RENAMENX`, `LPUSHX`, `RPUSHX`, `ZMSCORE`, `ZRANGEBYLEX`, `ZLEXCOUNT`, `BZPOPMIN`, `BZPOPMAX`, `PFADD`, `PFCOUNT`, `PFMERGE`, `CLIENT KILL`, `CLUSTER REPLICAS`, `ACL SAVE`/`LOAD`/`LOG`, `SETNX`, `SETEX`, `PSETEX`, `SUBSTR`, `GETSET`, `FLUSHALL`, `HINCRBYFLOAT`, and `ZUNIONSTORE`/`ZINTERSTORE`/`ZDIFFSTORE` (including cross-shard) all work as-is.

## Configuration mapping

Ember uses TOML instead of `redis.conf`. Configuration resolves from lowest to highest priority: built-in defaults, config file (`--config`), environment variables (`EMBER_` prefix), and CLI flags.

```bash
# start with a config file
ember-server --config /etc/ember/ember.toml

# override a setting via env var
EMBER_PORT=6381 ember-server --config /etc/ember/ember.toml
```

### Server and connections

| `redis.conf` | `ember.toml` | Notes |
|--------------|--------------|-------|
| `bind 127.0.0.1` | `bind = "127.0.0.1"` | Default is `127.0.0.1` |
| `port 6379` | `port = 6379` | Same default (`0` disables plaintext when `tls-port` is set) |
| `requirepass secret` | `requirepass = "secret"` | Prefer `--requirepass-file` / `EMBER_REQUIREPASS_FILE` in production |
| `aclfile /path/users.acl` | `aclfile = "/path/users.acl"` | Same `user <name> <rules...>` line format |
| `protected-mode yes` | `protected-mode = "yes"` | Default is `"yes"` |
| `maxclients 10000` | `maxclients = 10000` | Same default |
| `timeout 300` | `idle-timeout-secs = 300` | `0` disables idle timeout; write timeout still defaults to 300s |
| `tcp-backlog 511` | - | Managed by OS/Tokio |
| `databases 16` | - | Ember has a single database |
| `hz 10` | `active-expiry-interval-ms = 100` | Background expiry sweep interval |

### Memory

| `redis.conf` | `ember.toml` | Notes |
|--------------|--------------|-------|
| `maxmemory 256mb` | `maxmemory = "256mb"` | Accepts `kb`, `mb`, `gb` suffixes (quoted string in TOML) |
| `maxmemory-policy noeviction` | `maxmemory-policy = "noeviction"` | Supports `noeviction` and `allkeys-lru` |
| `active-defrag-enabled yes` | - | Not implemented |

Eviction begins at 90% of `maxmemory` (`max_memory_effective`), using random sampling across the shard.

### Persistence

| `redis.conf` | `ember.toml` | Notes |
|--------------|--------------|-------|
| `appendonly yes` | `appendonly = true` | Requires `data-dir` |
| `appendfsync everysec` | `appendfsync = "everysec"` | `always`, `everysec`, or `no` |
| `dir /var/lib/redis` | `data-dir = "/var/lib/ember"` | Stores per-shard `.aof` and `.snap` files |
| `save 900 1` | `save-interval-secs = 900` | Periodic automatic snapshot every N seconds (`0` disables; CLI: `--save-interval`) |
| `appendfilename` / `dbfilename` | - | Managed per shard (`shard-{id}.aof`, `shard-{id}.snap`) |
| `rdbcompression yes` | - | Not applicable |

Ember writes one AOF and one snapshot file per shard inside `data-dir`, and replays shards in parallel on startup. `BGSAVE` and `BGREWRITEAOF` run forkless point-in-time snapshots in the background without calling `fork()` or blocking shard traffic on disk or encryption I/O; monitor progress with `INFO persistence`.

### Monitoring

| `redis.conf` | `ember.toml` | Notes |
|--------------|--------------|-------|
| `slowlog-log-slower-than 10000` | `slowlog-log-slower-than = 10000` | Microseconds (`-1` disables) |
| `slowlog-max-len 128` | `slowlog-max-len = 128` | |
| `latency-tracking yes` | `metrics-port = 9100` | Built-in Prometheus `/metrics` histograms and `/health` JSON |
| `loglevel notice` | - | Controlled via `RUST_LOG` env var (for example `RUST_LOG=info`) |

### TLS

| `redis.conf` | `ember.toml` | Notes |
|--------------|--------------|-------|
| `tls-port 6381` | `tls-port = 6381` | Must differ from `port` and `grpc-port` (default `6380` in `grpc` builds) |
| `tls-cert-file /path/to/cert.pem` | `tls-cert-file = "/path/to/cert.pem"` | |
| `tls-key-file /path/to/key.pem` | `tls-key-file = "/path/to/key.pem"` | |
| `tls-ca-cert-file /path/to/ca.pem` | `tls-ca-cert-file = "/path/to/ca.pem"` | Enables mTLS when `tls-auth-clients` is `"auto"` or `"yes"` |
| `tls-auth-clients yes` | `tls-auth-clients = "yes"` | `"auto"` (default), `"yes"`, or `"no"` |

### Cluster

| `redis.conf` | `ember.toml` | Notes |
|--------------|--------------|-------|
| `cluster-enabled yes` | `[cluster]` + `enabled = true` | Requires `data-dir` |
| `cluster-config-file nodes.conf` | - | Stored as `nodes.conf` inside `data-dir` |
| `cluster-node-timeout 15000` | `node-timeout-ms = 5000` | Default is 5000 ms |
| `cluster-announce-ip` | - | Ember uses `bind` |

A minimal cluster config:

```toml
bind = "10.0.1.11"
port = 6379
data-dir = "/var/lib/ember"

[cluster]
enabled = true
auth-pass = "shared-cluster-secret"
```

## Behavioral differences

These differences follow from Ember's sharded architecture and operational defaults.

### Threading model

Redis processes commands on a single main thread. Ember runs a shared-nothing shard per CPU core by default, with no cross-shard locks on the hot path. Throughput scales with core count when keys spread across shards; workloads hammering a single hot key stay bounded by one shard.

### Per-shard persistence files

Redis writes a single `appendonly.aof` and `dump.rdb`. Ember writes `shard-{id}.aof` and `shard-{id}.snap` per shard inside `data-dir` so startup recovers shards in parallel. Back up the entire `data-dir` instead of a single file, and keep `shards` unchanged across restarts.

### `RENAME`, `RENAMENX`, and `COPY` same-shard constraint

`RENAME`, `RENAMENX`, and `COPY` return an error if the source and destination keys hash to different shards. Use `{tag}` hash tags (such as `{user:1}:old` and `{user:1}:new`) to place both keys on the same shard.

### HyperLogLog key type

Redis stores HyperLogLogs inside string values, so `TYPE` returns `string`. Ember stores HyperLogLog as a dedicated data type (`TYPE` returns `hyperloglog`, `OBJECT ENCODING` returns `sparse` or `dense`). Applications that read raw HyperLogLog bytes with `GET` or `SET` will receive `WRONGTYPE`; use `PFADD`, `PFCOUNT`, and `PFMERGE` instead.

### Cluster configuration and failover

Like Redis Cluster, Ember uses 16,384 CRC16 hash slots, SWIM gossip for membership and failure detection, and config epochs for slot ownership. Failover elections rank replicas by replication offset and require votes from a majority of all primaries (including the failed primary); isolated primaries reject writes with `CLUSTERDOWN`.

### Memory limits and lazy freeing

Ember starts evicting (or returning OOM under `noeviction`) at 90% of `maxmemory` (`max_memory_effective`) to leave headroom for bursts and accounting variance. Large collections are handed off to a background drop thread even on `DEL`, so command latency stays steady.

### Protected mode

When the `default` user has no password and `bind` is a non-loopback address, protected mode refuses remote connections on RESP, gRPC, and metrics listeners. Set `requirepass` (or a password in `aclfile`), bind to `127.0.0.1`, or set `protected-mode = "no"` when running on a private container network.

### Single database

Ember has one database (`db0`) and does not support `SELECT`, `MOVE`, or `SWAPDB`. If you used Redis numbered databases for isolation, switch to key prefixes or separate Ember instances.

### Built-in Prometheus metrics

Ember serves `/metrics` and `/health` directly when `metrics-port` is set, without requiring an external `redis_exporter` sidecar.

## Migration steps

### 1. Audit command usage

Check your codebase against [compatibility.md](compatibility.md). Common replacements when coming from Redis:

| Redis usage | Ember equivalent |
|-------------|------------------|
| `SHUTDOWN` | Send `SIGTERM` to `ember-server` |
| `SELECT <db>` | Key prefixes or separate instances |
| `INFO all` | `INFO` (with no arguments) |
| Lua scripts (`EVAL` / `EVALSHA`) | Application logic or `WATCH`/`MULTI`/`EXEC` |

Commands including `HMSET`, `SETNX`, `SETEX`, `PSETEX`, `FLUSHALL`, `SUBSTR`, `HINCRBYFLOAT`, `LPUSHX`, `RPUSHX`, `ZMSCORE`, `ZRANGEBYLEX`, `ZLEXCOUNT`, `BZPOPMIN`, `BZPOPMAX`, `PFADD`, `PFCOUNT`, `PFMERGE`, `CLIENT KILL`, `CLUSTER REPLICAS`, `ACL SAVE`/`LOAD`/`LOG`, and `ZUNIONSTORE`/`ZINTERSTORE`/`ZDIFFSTORE` already work in Ember and need no changes.

### 2. Translate your config

Map your `redis.conf` into `ember.toml` using the tables above, or start from `ember-server --config-template > ember.toml`:

```toml
bind = "127.0.0.1"
port = 6379
requirepass = "your-password"
maxmemory = "256mb"
maxmemory-policy = "allkeys-lru"

appendonly = true
appendfsync = "everysec"
save-interval-secs = 900
data-dir = "/var/lib/ember"
```

### 3. Plan data migration

For cache workloads, the simplest path is to start Ember empty and let the application warm it up.

Ember does not import Redis RDB files directly. If you need to pre-populate persistent keys from Redis, write a short migration script using your language's Redis client that iterates keys with `SCAN`, inspects each key's `TYPE` and `PTTL`, reads its value with the type-appropriate command (`GET`, `HGETALL`, `LRANGE`, `SMEMBERS`, `ZRANGE WITHSCORES`), and writes it to Ember with the remaining TTL.

### 4. Start Ember

```bash
# single node with a config file
ember-server --config /etc/ember/ember.toml

# side-by-side testing while Redis still runs on 6379
# (avoid port 6380 if built with --features grpc, or pass --no-grpc)
ember-server --port 6381 --config /etc/ember/ember.toml
```

### 5. Verify with `ember-cli`

```bash
ember-cli --port 6381 -a your-password doctor
ember-cli --port 6381 -a your-password
```

`ember-cli doctor` prints a one-shot health summary covering ping latency, memory, persistence, stats, and cluster state. You can also run a smoke test in the REPL:

```text
> PING
PONG
> SET migration-test "hello"
OK
> GET migration-test
"hello"
> INFO server
```

### 6. Update client connection strings

Point your existing Redis client at Ember's host and port. In cluster mode, use a cluster-aware Redis client such as `ioredis` Cluster, `go-redis` `ClusterClient`, or `redis-py` `RedisCluster`. See [clients.md](clients.md) for RESP and gRPC client examples.

### 7. Enable monitoring

Set `metrics-port` in `ember.toml` and scrape `http://your-host:9100/metrics`:

```toml
metrics-port = 9100
```

Watch these metrics during cutover:

- `ember_commands_total`: command rate by `cmd`
- `ember_commands_duration_seconds`: per-command latency histogram
- `ember_memory_used_bytes`: total tracked memory across shards
- `ember_connections_active` and `ember_connections_rejected`: connection usage and rejections
- `ember_keyspace_hits_total` and `ember_keyspace_misses_total`: cache hit rate

### 8. Cut over traffic

Where possible, shadow traffic first by writing to both Redis and Ember while reading from Redis and comparing hit rates, latencies, and error logs. Once behavior matches, shift reads to Ember and retire Redis.
